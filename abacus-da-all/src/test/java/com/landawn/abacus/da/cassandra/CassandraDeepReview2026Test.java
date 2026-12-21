/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.w3c.dom.DOMException;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.detach.AttachmentPoint;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.type.DefaultUserDefinedType;
import com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SqlDialect;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.Throwables;
import com.landawn.abacus.util.Tuple;
import com.landawn.abacus.util.stream.Stream;
import com.landawn.abacus.util.u.Nullable;

public class CassandraDeepReview2026Test extends TestBase {

    @Test
    public void testPagedResultSetClearsCurrentRowsIteratorOnExhaustion() throws Exception {
        final AsyncResultSet firstPage = mock(AsyncResultSet.class);
        final AsyncResultSet secondPage = mock(AsyncResultSet.class);
        final ColumnDefinitions defs = mock(ColumnDefinitions.class);
        final Row r1 = mock(Row.class);
        final Row r2 = mock(Row.class);

        when(firstPage.currentPage()).thenReturn(List.of(r1));
        when(firstPage.hasMorePages()).thenReturn(true);
        when(firstPage.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(secondPage));
        when(secondPage.currentPage()).thenReturn(List.of(r2));
        when(secondPage.hasMorePages()).thenReturn(false);
        when(secondPage.getColumnDefinitions()).thenReturn(defs);
        when(secondPage.wasApplied()).thenReturn(true);

        final ResultSet wrapped = ResultSets.wrap(firstPage);
        assertSame(r1, wrapped.one());
        assertSame(r2, wrapped.one());
        assertNull(wrapped.one());
        assertFalse(wrapped.iterator().hasNext());

        final Field currentRowsField = wrapped.getClass().getDeclaredField("currentRows");
        currentRowsField.setAccessible(true);
        assertNull(currentRowsField.get(wrapped));
        assertSame(defs, wrapped.getColumnDefinitions());
        assertTrue(wrapped.wasApplied());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCqlMapperOmitsEmptyAttributesRejectsNullAttributeNameAndRoundTripsXml() throws Exception {
        final CqlMapper mapper = new CqlMapper();
        mapper.add("qNullAttrs", "SELECT * FROM users WHERE id = ?", null);
        mapper.add("qEmptyAttrs", "SELECT * FROM users WHERE name = ?", Collections.emptyMap());
        mapper.add("qWithAttrs", "SELECT * FROM users WHERE age = ?", Map.of("timeout", "1500"));

        final Field attrsMapField = CqlMapper.class.getDeclaredField("attrsMap");
        attrsMapField.setAccessible(true);
        final Map<String, Map<String, String>> internalAttrs = (Map<String, Map<String, String>>) attrsMapField.get(mapper);

        assertEquals(1, internalAttrs.size());
        assertTrue(internalAttrs.containsKey("qWithAttrs"));
        assertSame(ImmutableMap.empty(), mapper.getAttributes("qNullAttrs"));
        assertSame(ImmutableMap.empty(), mapper.getAttributes("qEmptyAttrs"));
        assertNull(mapper.getAttributes("unknownId"));

        final ByteArrayOutputStream baos = new ByteArrayOutputStream();
        mapper.saveTo(baos);
        final CqlMapper reloaded = CqlMapper.loadFrom(new ByteArrayInputStream(baos.toByteArray()));
        assertEquals(mapper, reloaded);
        assertEquals("1500", reloaded.getAttributes("qWithAttrs").get("timeout"));
        assertTrue(reloaded.getAttributes("qEmptyAttrs").isEmpty());

        final Map<String, String> corruptAttrs = new HashMap<>();
        corruptAttrs.put(null, "bad");
        internalAttrs.put("qEmptyAttrs", corruptAttrs);
        final DOMException domEx = assertThrows(DOMException.class, () -> mapper.saveTo(new ByteArrayOutputStream()));
        assertEquals(DOMException.INVALID_CHARACTER_ERR, domEx.code);
    }

    @Test
    public void testParsedCqlBackticksKeepCommentsInsideIbatisAndEscapedBackslashesInQuotedNames() {
        final ParsedCql withBackticks = ParsedCql.parse("UPDATE t SET l = [:a, :b], note = '`quoted`' WHERE id = :id");
        assertEquals("UPDATE t SET l = [?, ?], note = '`quoted`' WHERE id = ?", withBackticks.parameterizedCql());
        assertEquals(Map.of(0, "a", 1, "b", 2, "id"), withBackticks.namedParameters());

        final ParsedCql keepCommentsIbatis = ParsedCql
                .parse("-- Keep comments\nUPDATE t SET m = m + { #{k /* inline meta */, jdbcType=TEXT}:#{v} } WHERE id = #{id}");
        assertEquals(3, keepCommentsIbatis.parameterCount());
        assertEquals(Map.of(0, "k", 1, "v", 2, "id"), keepCommentsIbatis.namedParameters());
        assertFalse(keepCommentsIbatis.parameterizedCql().contains("#{"));

        final ParsedCql escapedNamed = ParsedCql.parse("SELECT * FROM t WHERE a = :\"x\\y\" AND b = :'m\\n'");
        assertEquals("SELECT * FROM t WHERE a = ? AND b = ?", escapedNamed.parameterizedCql());
        assertEquals(Map.of(0, "\"x\\y\"", 1, "'m\\n'"), escapedNamed.namedParameters());

        final ParsedCql escapedIbatis = ParsedCql.parse("SELECT * FROM t WHERE a = #{\"x\\y\"} AND b = #{map['m\\n']}");
        assertEquals("SELECT * FROM t WHERE a = ? AND b = ?", escapedIbatis.parameterizedCql());
        assertEquals(Map.of(0, "\"x\\y\"", 1, "map['m\\n']"), escapedIbatis.namedParameters());
    }

    @Test
    public void testCqlBuilderRejectsNonCassandraDialectsAndSubQuery() {
        final SqlDialect backtickDialect = SqlDialect.builder().identifierQuote(SqlDialect.IdentifierQuote.BACKTICK).build();
        final SqlDialect mysqlDialect = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of("MySQL", "8.0")).build();
        final SqlDialect cassandraDialect = SqlDialect.builder()
                .productInfo(SqlDialect.ProductInfo.of("Apache Cassandra", "5.0"))
                .identifierQuote(SqlDialect.IdentifierQuote.DOUBLE_QUOTE)
                .build();

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(backtickDialect)),
                () -> assertThrows(IllegalArgumentException.class, () -> new CqlBuilder.Dsl(backtickDialect)),
                () -> assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(mysqlDialect)),
                () -> assertThrows(IllegalArgumentException.class, () -> new CqlBuilder.Dsl(mysqlDialect)),
                () -> assertNotNull(CqlBuilder.Dsl.forDialect(cassandraDialect)),
                () -> assertThrows(UnsupportedOperationException.class, () -> PSC.select("id").from("users").toSubQuery()));
    }

    @Test
    public void testCqlBuilderSlashSlashCommentsDefensiveCopiesEmptyInsertExclusionsAndAcronymKeyRegistration() {
        final String selectWithLineComment = PSC.select("id")
                .from("users")
                .where(Filters.eq("id", 1))
                .append(" // allow filtering in comment")
                .allowFiltering()
                .build()
                .query();
        assertEquals("SELECT id FROM users WHERE id = ? // allow filtering in comment\n ALLOW FILTERING", selectWithLineComment);

        final String updateWithIfLineComment = PSC.update("users")
                .set("name", "Ada")
                .where(Filters.eq("id", 1))
                .append(" // conditional")
                .onlyIf(Filters.eq("name", "Old"))
                .build()
                .query();
        assertEquals("UPDATE users SET name = ? WHERE id = ? // conditional\n IF name = ?", updateWithIfLineComment);

        final List<String> callerCols = new ArrayList<>(List.of("firstName", "lastName"));
        final CqlBuilder selectBuilder = PSC.select(callerCols);
        callerCols.add("mutatedAfterStage");
        assertEquals("SELECT first_name AS \"firstName\", last_name AS \"lastName\" FROM account", selectBuilder.from("account").build().query());

        final Map<String, Object> callerProps = new LinkedHashMap<>();
        callerProps.put("firstName", "Ada");
        final CqlBuilder insertBuilder = PSC.insert(callerProps);
        callerProps.put("lastName", "Lovelace");
        final SP insertSp = insertBuilder.into("account").build();
        assertEquals("INSERT INTO account (first_name) VALUES (?)", insertSp.query());
        assertEquals(List.of("Ada"), insertSp.parameters());

        final SP insertIntoSp = PSC.insertInto(AcronymKeyEntity.class, Collections.emptySet()).build();
        assertTrue(insertIntoSp.query().startsWith("INSERT INTO acronym_key_entity ("), insertIntoSp.query());

        try {
            CassandraExecutorBase.registerKeys(RegisteredAcronymEntity.class, List.of("URLId"));
            final String updateCql = PSC.update(RegisteredAcronymEntity.class).where(Filters.eq("urlId", "u1")).build().query();
            assertEquals("UPDATE registered_acronym_entity SET label = ? WHERE url_id = ?", updateCql);
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(RegisteredAcronymEntity.class);
        }
    }

    @Test
    public void testMemoizedFunctionReplaysOutcomeAndReleasesCapturedFunction() throws Exception {
        final AtomicReference<Object> heavyCapture = new AtomicReference<>(new byte[64]);
        final Throwables.Function<String, String, Exception> fn = AsyncCassandraExecutorBase.memoize(input -> {
            assertNotNull(heavyCapture.get());
            return "ok:" + input;
        });

        final Field funcField = fn.getClass().getDeclaredField("func");
        funcField.setAccessible(true);
        assertNotNull(funcField.get(fn));

        assertEquals("ok:1", fn.apply("1"));
        assertNull(funcField.get(fn));
        assertEquals("ok:1", fn.apply("2"));

        final AssertionError err = new AssertionError("boom");
        final Throwables.Function<String, String, Exception> failingFn = AsyncCassandraExecutorBase.memoize(input -> {
            throw err;
        });
        assertSame(err, assertThrows(AssertionError.class, () -> failingFn.apply("a")));
        assertNull(funcField.get(failingFn));
        assertSame(err, assertThrows(AssertionError.class, () -> failingFn.apply("b")));
    }

    @Test
    public void testMemoizedFunctionReplaysSneakyThrownCheckedThrowable() {
        // A checked Throwable that is neither an Exception nor an Error, sneaky-thrown by func, is replayed too: the earlier code's catch
        // (Exception | Error) let it escape before applied was set, so the second apply re-ran func (calls[0] was 2).
        final OddThrowable odd = new OddThrowable();
        final int[] calls = { 0 };
        final Throwables.Function<String, String, Exception> fn = AsyncCassandraExecutorBase.memoize(input -> {
            calls[0]++;
            throw CassandraDeepReview2026Test.<RuntimeException> sneakyThrow(odd);
        });

        assertSame(odd, assertThrows(OddThrowable.class, () -> fn.apply("a")));
        assertSame(odd, assertThrows(OddThrowable.class, () -> fn.apply("b")));
        assertEquals(1, calls[0]);
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> E sneakyThrow(final Throwable e) throws E {
        throw (E) e;
    }

    private static final class OddThrowable extends Throwable {
        private static final long serialVersionUID = 1L;

        OddThrowable() {
            super("odd");
        }
    }

    @Test
    public void testPositionalSpSingleMapAndCollectionArgumentsBindPositionallySyncAndAsync() throws Exception {
        final DataType mapType = DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT);
        final Map<String, Integer> mapValue = Map.of("otherKey", 9);

        try (Fixture fixture = new Fixture(new String[] { "tags" }, mapType)) {
            final SP sp = PSC.insert(Map.of("tags", mapValue)).into("items").build();
            fixture.executor.execute(sp);
            assertEquals(1, fixture.binds.size());
            assertEquals(mapValue, fixture.binds.get(0)[0]);

            fixture.binds.clear();
            when(fixture.session.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(mock(AsyncResultSet.class)));
            fixture.executor.async().execute(sp).get();
            assertEquals(1, fixture.binds.size());
            assertEquals(mapValue, fixture.binds.get(0)[0]);
        }

        final DataType listType = DataTypes.listOf(DataTypes.TEXT);
        final List<String> listValue = List.of("a", "b");

        try (Fixture fixture = new Fixture(new String[] { "items" }, listType)) {
            when(fixture.session.execute(any(Statement.class)))
                    .thenAnswer(inv -> rows(new String[] { "items" }, new DataType[] { listType }, new Object[][] { { listValue } }));
            final List<ContainerConditionBean> syncRows = fixture.executor.list(ContainerConditionBean.class, Filters.eq("items", listValue));
            assertEquals(1, syncRows.size());
            assertEquals(listValue, fixture.binds.get(0)[0]);

            // A String[] for a list<text> column is one positional SP value, converted to the list: it was expanded as a
            // two-value parameter container ("Too many parameters ... expected 1 but got 2").
            fixture.binds.clear();
            final List<ContainerConditionBean> arraySyncRows = fixture.executor.list(ContainerConditionBean.class,
                    Filters.eq("items", new String[] { "a", "b" }));
            assertEquals(1, arraySyncRows.size());
            assertEquals(1, fixture.binds.size());
            assertEquals(listValue, fixture.binds.get(0)[0]);

            fixture.binds.clear();
            final Row asyncRow = rows(new String[] { "items" }, new DataType[] { listType }, new Object[][] { { listValue } }).one();
            final ColumnDefinitions asyncColumns = asyncRow.getColumnDefinitions();
            final AsyncResultSet asyncRs = mock(AsyncResultSet.class);
            when(asyncRs.currentPage()).thenReturn(List.of(asyncRow));
            when(asyncRs.getColumnDefinitions()).thenReturn(asyncColumns);
            when(fixture.session.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(asyncRs));
            final List<ContainerConditionBean> arrayAsyncRows = fixture.executor.async()
                    .list(ContainerConditionBean.class, Filters.eq("items", new String[] { "a", "b" }))
                    .get();
            assertEquals(1, arrayAsyncRows.size());
            assertEquals(listValue, arrayAsyncRows.get(0).getItems());
            assertEquals(1, fixture.binds.size());
            assertEquals(listValue, fixture.binds.get(0)[0]);

            // The batch path (buildPositionalSpBatch) binds the generated SP values positionally as well.
            fixture.binds.clear();
            fixture.executor.batchInsert(ContainerConditionBean.class, List.of(Map.<String, Object> of("items", new String[] { "a", "b" })), BatchType.LOGGED);
            assertEquals(1, fixture.binds.size());
            assertEquals(listValue, fixture.binds.get(0)[0]);
        }
    }

    /**
     * Every Condition-based entry point runs its builder-generated {@code SP} in the
     * positional-SP scope, so a single {@code list<text>} value is bound as the one marker's value (not unpacked as a
     * two-value parameter container), and leaves the scope cleared afterwards. A guard for an intermediate version of this change (every entry
     * point was already scoped); in earlier versions, which had no scope, the list was unpacked.
     */
    @Test
    public void testEveryConditionEntryPointBindsItsSpPositionallyAndClearsTheScope() throws Exception {
        final DataType listType = DataTypes.listOf(DataTypes.TEXT);
        final List<String> listValue = List.of("a", "b");
        final String[] names = { "items" };
        final DataType[] types = { listType };

        try (Fixture fixture = new Fixture(names, listType)) {
            final List<Boolean> scopeAtBind = new ArrayList<>();
            // Set per entry point below: prepared statements are cached, so the prepared query text cannot tell the calls apart.
            final AtomicReference<String> lastQuery = new AtomicReference<>("");

            when(fixture.prepared.bind(any(Object[].class))).thenAnswer(inv -> {
                fixture.binds.add(((Object[]) inv.getRawArguments()[0]).clone());
                scopeAtBind.add(CassandraExecutorBase.isPositionalSpParameters());
                return mock(BoundStatement.class);
            });
            // A count query reads a bigint; every other query reads the list column.
            when(fixture.session.execute(any(Statement.class))).thenAnswer(
                    inv -> lastQuery.get().contains("count(") ? rows(new String[] { "count" }, new DataType[] { DataTypes.BIGINT }, new Object[][] { { 1L } })
                            : rows(names, types, new Object[][] { { listValue } }));
            // Stubbed up front: Mockito rejects stubbing another mock inside an answer.
            final AsyncResultSet asyncCountRs = asyncPage(rows(new String[] { "count" }, new DataType[] { DataTypes.BIGINT }, new Object[][] { { 1L } }));
            final AsyncResultSet asyncListRs = asyncPage(rows(names, types, new Object[][] { { listValue } }));
            when(fixture.session.executeAsync(any(Statement.class)))
                    .thenAnswer(inv -> CompletableFuture.completedFuture(lastQuery.get().contains("count(") ? asyncCountRs : asyncListRs));

            final CassandraExecutor executor = fixture.executor;
            final AsyncCassandraExecutor async = executor.async();
            final Class<ContainerConditionBean> cls = ContainerConditionBean.class;
            final List<String> select = List.of("items");
            final SP sp = PSC.update("container_condition_bean").set("items").where(Filters.eq("items", listValue)).build();

            final Map<String, Throwables.Callable<Object, Exception>> entryPoints = new LinkedHashMap<>();
            entryPoints.put("exists", () -> executor.exists(cls, Filters.eq("items", listValue)));
            entryPoints.put("count", () -> executor.count(cls, Filters.eq("items", listValue)));
            entryPoints.put("findFirst", () -> executor.findFirst(cls, select, Filters.eq("items", listValue)).orElseThrow());
            entryPoints.put("list", () -> executor.list(cls, select, Filters.eq("items", listValue)));
            entryPoints.put("query", () -> executor.query(cls, select, Filters.eq("items", listValue)));
            entryPoints.put("queryForSingleValue", () -> executor.queryForSingleValue(cls, List.class, "items", Filters.eq("items", listValue)));
            entryPoints.put("queryForSingleNonNull", () -> executor.queryForSingleNonNull(cls, List.class, "items", Filters.eq("items", listValue)));
            entryPoints.put("stream", () -> executor.stream(cls, select, Filters.eq("items", listValue)).toList());
            entryPoints.put("execute(SP)", () -> executor.execute(sp));
            entryPoints.put("async exists", () -> async.exists(cls, Filters.eq("items", listValue)).get());
            entryPoints.put("async count", () -> async.count(cls, Filters.eq("items", listValue)).get());
            entryPoints.put("async findFirst", () -> async.findFirst(cls, select, Filters.eq("items", listValue)).get().orElseThrow());
            entryPoints.put("async list", () -> async.list(cls, select, Filters.eq("items", listValue)).get());
            entryPoints.put("async query", () -> async.query(cls, select, Filters.eq("items", listValue)).get());
            entryPoints.put("async queryForSingleValue", () -> async.queryForSingleValue(cls, List.class, "items", Filters.eq("items", listValue)).get());
            entryPoints.put("async queryForSingleNonNull", () -> async.queryForSingleNonNull(cls, List.class, "items", Filters.eq("items", listValue)).get());
            entryPoints.put("async stream", () -> async.stream(cls, select, Filters.eq("items", listValue)).get().toList());
            entryPoints.put("async execute(SP)", () -> async.execute(sp).get());

            for (final Map.Entry<String, Throwables.Callable<Object, Exception>> entryPoint : entryPoints.entrySet()) {
                final String name = entryPoint.getKey();
                fixture.binds.clear();
                scopeAtBind.clear();
                lastQuery.set(name.endsWith("count") ? "count(" : name);

                assertNotNull(entryPoint.getValue().call(), name);
                assertEquals(1, fixture.binds.size(), name);
                assertEquals(1, fixture.binds.get(0).length, name);
                assertEquals(listValue, fixture.binds.get(0)[0], name);
                // consumePositionalSpParameters() clears the ThreadLocal at prepareStatement entry so callbacks
                // running during driver bind (codecs, request trackers, bean getters) never see a leaked TRUE flag.
                assertEquals(List.of(Boolean.FALSE), scopeAtBind, name);
                assertFalse(CassandraExecutorBase.isPositionalSpParameters(), name);
                assertNull(positionalSpThreadLocal().get(), name);
            }

            // A failing statement leaves no flag behind on the thread (sync, and async when the submission itself throws).
            final IllegalStateException boom = new IllegalStateException("boom");
            doThrow(boom).when(fixture.session).execute(any(Statement.class));
            doThrow(boom).when(fixture.session).executeAsync(any(Statement.class));
            assertThrows(RuntimeException.class, () -> executor.list(cls, select, Filters.eq("items", listValue)));
            assertNull(positionalSpThreadLocal().get());
            assertThrows(RuntimeException.class, () -> async.list(cls, select, Filters.eq("items", listValue)));
            assertNull(positionalSpThreadLocal().get());
        }
    }

    /**
     * {@code withPositionalSpParameters} restores the previous state whether its action
     * returns or throws: a nested scope keeps the flag set for the rest of the outer one, and the outermost scope removes the
     * thread-local value (not just sets it to {@code false}). A guard; an intermediate version of this change already behaved so.
     */
    @Test
    public void testPositionalSpScopeIsClearedAfterThrowAndRestoredAfterNesting() throws Exception {
        assertFalse(CassandraExecutorBase.isPositionalSpParameters());

        final RuntimeException boom = new RuntimeException("boom");
        assertSame(boom, assertThrows(RuntimeException.class, () -> CassandraExecutorBase.withPositionalSpParameters(() -> {
            assertTrue(CassandraExecutorBase.isPositionalSpParameters());
            throw boom;
        })));
        assertFalse(CassandraExecutorBase.isPositionalSpParameters());
        assertNull(positionalSpThreadLocal().get());

        final String result = CassandraExecutorBase.withPositionalSpParameters(() -> {
            assertSame(boom, assertThrows(RuntimeException.class, () -> CassandraExecutorBase.withPositionalSpParameters(() -> {
                throw boom;
            })));
            assertTrue(CassandraExecutorBase.isPositionalSpParameters(), "an inner scope that threw must leave the outer scope set");

            final String inner = CassandraExecutorBase.withPositionalSpParameters(() -> "inner");
            assertTrue(CassandraExecutorBase.isPositionalSpParameters(), "an inner scope that returned must leave the outer scope set");

            return inner;
        });

        assertEquals("inner", result);
        assertFalse(CassandraExecutorBase.isPositionalSpParameters());
        assertNull(positionalSpThreadLocal().get());

        // A Boolean.FALSE someone left on the thread is not "set": the scope ends by removing the value.
        positionalSpThreadLocal().set(Boolean.FALSE);

        try {
            assertFalse(CassandraExecutorBase.isPositionalSpParameters());
            assertEquals(1, (int) CassandraExecutorBase.withPositionalSpParameters(() -> 1));
            assertNull(positionalSpThreadLocal().get());
        } finally {
            positionalSpThreadLocal().remove();
        }
    }

    /** A one-page async result holding the single row of {@code rs}; its page list can be read any number of times. */
    private static AsyncResultSet asyncPage(final ResultSet rs) {
        final Row row = rs.one();
        final ColumnDefinitions columns = row.getColumnDefinitions();
        final AsyncResultSet asyncRs = mock(AsyncResultSet.class);
        when(asyncRs.currentPage()).thenReturn(List.of(row));
        when(asyncRs.getColumnDefinitions()).thenReturn(columns);
        return asyncRs;
    }

    @SuppressWarnings("unchecked")
    private static ThreadLocal<Boolean> positionalSpThreadLocal() throws ReflectiveOperationException {
        final Field field = CassandraExecutorBase.class.getDeclaredField("POSITIONAL_SP_PARAMETERS");
        field.setAccessible(true);
        return (ThreadLocal<Boolean>) field.get(null);
    }

    @Test
    public void testSingleMarkerMapDisambiguationAndSingleElementSetBundle() {
        try (Fixture scalarFixture = new Fixture(new String[] { "id" }, DataTypes.INT)) {
            scalarFixture.executor.execute("DELETE FROM users WHERE id = ?", Map.of("id", 42));
            assertEquals(42, scalarFixture.binds.get(0)[0]);

            scalarFixture.binds.clear();
            scalarFixture.executor.execute("DELETE FROM users WHERE id = ?", Set.of(77));
            assertEquals(77, scalarFixture.binds.get(0)[0]);
        }

        final DataType mapType = DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT);
        final Map<String, Integer> columnMap = Map.of("tags", 123);
        try (Fixture mapColumnFixture = new Fixture(new String[] { "tags" }, mapType)) {
            mapColumnFixture.executor.execute("UPDATE users SET tags = ? WHERE id = 1", columnMap);
            assertEquals(columnMap, mapColumnFixture.binds.get(0)[0]);

            // A Map keyed by the column name whose value is the column's map is the named-parameter container: the codec does not
            // accept {tags={a=1}} as a map<text,int>, so {a=1} is bound (the outer map was bound as the column value).
            mapColumnFixture.binds.clear();
            mapColumnFixture.executor.execute("UPDATE users SET tags = ? WHERE id = 1", Map.of("tags", Map.of("a", 1)));
            assertEquals(Map.of("a", 1), mapColumnFixture.binds.get(0)[0]);
        }

        // A single-element bundle whose element the list<int> codec accepts is unwrapped: [1, 2] is bound, not [[1, 2]].
        try (Fixture listColumnFixture = new Fixture(new String[] { "nums" }, DataTypes.listOf(DataTypes.INT))) {
            listColumnFixture.executor.execute("UPDATE users SET nums = ? WHERE id = 1", List.of(List.of(1, 2)));
            assertEquals(List.of(1, 2), listColumnFixture.binds.get(0)[0]);
        }
    }

    @Test
    public void testRawRowTargetShortCircuitsOnMultiColumnRowsSyncAndAsync() throws Exception {
        final DataType[] colTypes = { DataTypes.INT, DataTypes.TEXT };
        final String[] colNames = { "id", "name" };

        try (Fixture fixture = new Fixture(new String[] { "id" }, DataTypes.INT)) {
            when(fixture.session.execute(any(Statement.class))).thenAnswer(inv -> rows(colNames, colTypes, new Object[][] { { 1, "Ada" } }));

            final Row onlyOne = fixture.executor.findFirst(Row.class, "SELECT id, name FROM users WHERE id = ?", 1).orElseThrow();
            assertEquals(1, onlyOne.getObject(0));
            assertEquals("Ada", onlyOne.getObject(1));

            try (Stream<Row> rowStream = fixture.executor.stream(Row.class, "SELECT id, name FROM users WHERE id = ?", 1)) {
                final List<Row> streamed = rowStream.toList();
                assertEquals(1, streamed.size());
                assertEquals("Ada", streamed.get(0).getObject(1));
            }

            final ResultSet multiRs = rows(colNames, colTypes, new Object[][] { { 2, "Grace" } });
            final List<Row> listed = CassandraExecutor.toList(multiRs, Row.class);
            assertEquals(1, listed.size());
            assertEquals(2, listed.get(0).getObject(0));

            final AsyncResultSet asyncRs = mock(AsyncResultSet.class);
            final Row asyncRow = rows(colNames, colTypes, new Object[][] { { 3, "Linus" } }).one();
            when(asyncRs.currentPage()).thenReturn(List.of(asyncRow));
            when(fixture.session.executeAsync(any(Statement.class))).thenReturn(CompletableFuture.completedFuture(asyncRs));

            final Row foundAsync = fixture.executor.async().findFirst(Row.class, "SELECT id, name FROM users WHERE id = ?", 3).get().orElseThrow();
            assertSame(asyncRow, foundAsync);
        }
    }

    @Test
    public void testExtractDataAndToEntityConvertContainersArraysAndWrappers() throws Exception {
        final Instant instant = Instant.parse("2025-05-01T10:15:30Z");
        final LocalDateTime expectedLdt = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
        final InetAddress expectedInet = InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 });

        final String[] names = { "longList", "longMap", "longArray", "createdAt", "host", "holderList" };
        final DataType[] types = { DataTypes.listOf(DataTypes.INT), DataTypes.mapOf(DataTypes.TEXT, DataTypes.INT), DataTypes.listOf(DataTypes.INT),
                DataTypes.TIMESTAMP, DataTypes.INET, DataTypes.listOf(DataTypes.INT) };
        final Object[][] rowValues = { { List.of(10, 20), Map.of("k", 30), List.of(40, 50), instant, expectedInet, List.of(60) } };

        final var dataset = CassandraExecutor.extractData(rows(names, types, rowValues), RichTargetBean.class);
        assertEquals(List.of(10L, 20L), dataset.getColumn("longList").get(0));
        assertInstanceOf(Long.class, ((List<?>) dataset.getColumn("longList").get(0)).get(0));
        assertEquals(Map.of("k", 30L), dataset.getColumn("longMap").get(0));
        assertArrayEquals(new Long[] { 40L, 50L }, (Long[]) dataset.getColumn("longArray").get(0));
        assertEquals(java.util.Optional.of(expectedLdt), dataset.getColumn("createdAt").get(0));
        assertEquals(Nullable.of("127.0.0.1"), dataset.getColumn("host").get(0));
        assertEquals(Holder.of(List.of(60L)), dataset.getColumn("holderList").get(0));

        final RichTargetBean entity = CassandraExecutor.toEntity(rows(names, types, rowValues).one(), RichTargetBean.class);
        assertEquals(List.of(10L, 20L), entity.getLongList());
        assertEquals(Map.of("k", 30L), entity.getLongMap());
        assertArrayEquals(new Long[] { 40L, 50L }, entity.getLongArray());
        assertEquals(java.util.Optional.of(expectedLdt), entity.getCreatedAt());
        assertEquals(Nullable.of("127.0.0.1"), entity.getHost());
        assertEquals(List.of(60L), entity.getHolderList().value());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCloseAttachesSuppressedExceptionWhenBothSessionAndPoolCloseThrow() throws Exception {
        final CqlSession session = mock(CqlSession.class);
        final DriverContext context = mock(DriverContext.class);
        when(session.getContext()).thenReturn(context);
        when(context.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);

        final CassandraExecutor executor = new CassandraExecutor(session);
        final RuntimeException sessionFailure = new IllegalStateException("session close failed");
        final RuntimeException poolFailure = new IllegalArgumentException("pool close failed");
        doThrow(sessionFailure).when(session).close();

        final Field poolField = CassandraExecutor.class.getDeclaredField("preparedStatementPool");
        poolField.setAccessible(true);
        final KeyedObjectPool<String, ?> realPool = (KeyedObjectPool<String, ?>) poolField.get(executor);
        realPool.close();

        final KeyedObjectPool<String, ?> mockPool = mock(KeyedObjectPool.class);
        doThrow(poolFailure).when(mockPool).close();
        poolField.set(executor, mockPool);

        final RuntimeException thrown = assertThrows(RuntimeException.class, executor::close);
        assertSame(sessionFailure, thrown);
        assertEquals(1, thrown.getSuppressed().length);
        assertSame(poolFailure, thrown.getSuppressed()[0]);
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testUdtCodecUnwrapsOptionalFieldsAndRejectsObjectClassOnSerialize() {
        final CodecRegistry registry = new DefaultCodecRegistry("udt-review-test");
        final UserDefinedType udt = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("opt_udt"), false,
                List.of(CqlIdentifier.fromInternal("name"), CqlIdentifier.fromInternal("count")), List.of(DataTypes.TEXT, DataTypes.INT),
                new AttachmentPoint() {
                    @Override
                    public ProtocolVersion getProtocolVersion() {
                        return ProtocolVersion.V4;
                    }

                    @Override
                    public CodecRegistry getCodecRegistry() {
                        return registry;
                    }
                });

        final CassandraExecutor.UDTCodec<Map> mapCodec = CassandraExecutor.UDTCodec.create(udt, Map.class);
        final Map<String, Object> input = new LinkedHashMap<>();
        input.put("name", java.util.Optional.of("Ada"));
        input.put("count", Nullable.empty());

        final Map decoded = mapCodec.decode(mapCodec.encode(input, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals("Ada", decoded.get("name"));
        assertNull(decoded.get("count"));

        // serialize dispatches on the codec's declared Java class, not on the value's runtime class: a UDTCodec<Object> is neither
        // a Collection, Map nor bean codec, so it rejects a plain Object and also a List value (which was serialized field by field).
        final CassandraExecutor.UDTCodec<Object> objectCodec = CassandraExecutor.UDTCodec.create(udt, Object.class);
        assertThrows(IllegalArgumentException.class, () -> objectCodec.encode(new Object(), ProtocolVersion.V4));
        assertThrows(IllegalArgumentException.class, () -> objectCodec.encode(List.of("Ada", 1), ProtocolVersion.V4));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testUdtTimestampFieldRejectsFractionalDoubleAndUnwrapsOptionalEpochMillis() {
        final CodecRegistry registry = new DefaultCodecRegistry("udt-ts-review-test");
        final UserDefinedType udt = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("ts_udt"), false,
                List.of(CqlIdentifier.fromInternal("ts")), List.of(DataTypes.TIMESTAMP), new AttachmentPoint() {
                    @Override
                    public ProtocolVersion getProtocolVersion() {
                        return ProtocolVersion.V4;
                    }

                    @Override
                    public CodecRegistry getCodecRegistry() {
                        return registry;
                    }
                });

        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(udt, Map.class);

        // A fractional number would lose its fraction as epoch milliseconds (1.5 was stored as 1 ms): rejected.
        final Map<String, Object> fractional = new HashMap<>();
        fractional.put("ts", 1.5d);
        assertThrows(CodecNotFoundException.class, () -> codec.encode(fractional, ProtocolVersion.V4));

        // An Optional of epoch milliseconds is unwrapped and converted like a bare Long (it failed with CodecNotFoundException).
        final Map<String, Object> wrapped = new HashMap<>();
        wrapped.put("ts", java.util.Optional.of(5L));
        final Map decoded = codec.decode(codec.encode(wrapped, ProtocolVersion.V4), ProtocolVersion.V4);
        assertEquals(Instant.ofEpochMilli(5L), decoded.get("ts"));
    }

    @Test
    public void testRegisterKeysKeepsAcronymGetterNameBesideFieldOnlySibling() {
        try {
            CassandraExecutorBase.registerKeys(CollidingAcronymKeyEntity.class, List.of("URL"));

            // The key is the getter-backed property URL, not the distinct field-only property url beside it (which "url", the
            // name abacus-common before 8.3.5 derived from getURL(), names): the condition reads getURL() (it read the
            // field-only url).
            assertEquals(List.of("URL"), CassandraExecutorBase.getKeyNames(CollidingAcronymKeyEntity.class));

            final CollidingAcronymKeyEntity entity = new CollidingAcronymKeyEntity();
            entity.setURL("getterVal");
            entity.url = "fieldVal";
            entity.setLabel("l");
            assertEquals(Filters.eq("URL", "getterVal"), CassandraExecutorBase.entityToCondition(entity));

            // The same for a getter whose derived name differs from its property name whatever the library version:
            // getUserId() of the property userID derives "userId", which names the distinct field-only property userId.
            assertEquals("userId", Beans.getPropNameByMethod(CollidingMismatchedKeyEntity.class.getMethod("getUserId")));
            CassandraExecutorBase.registerKeys(CollidingMismatchedKeyEntity.class, List.of("userID"));
            assertEquals(List.of("userID"), CassandraExecutorBase.getKeyNames(CollidingMismatchedKeyEntity.class));

            final CollidingMismatchedKeyEntity mismatched = new CollidingMismatchedKeyEntity();
            mismatched.setUserId(7);
            mismatched.userId = "fieldVal";
            assertEquals(Filters.eq("userID", 7), CassandraExecutorBase.entityToCondition(mismatched));
        } catch (final NoSuchMethodException e) {
            throw new AssertionError(e);
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(CollidingAcronymKeyEntity.class);
            CassandraExecutorBase.entityKeyNamesMap.remove(CollidingMismatchedKeyEntity.class);
        }
    }

    @Test
    public void testAcronymGetterKeyIsExcludedFromUpdatesAndFoundInBatchMapRows() {
        try (Fixture fixture = new Fixture(new String[] { "label", "url" }, DataTypes.TEXT, DataTypes.TEXT)) {
            // The key is in the registry as "url", a spelling that is not the property name URL (what registerKeys(["URL"])
            // stored with abacus-common before 8.3.5; it stores the property name now, see the end of this test).
            CassandraExecutorBase.entityKeyNamesMap.put(AcronymGetterKeyEntity.class, Tuple.of(ImmutableList.of("url"), ImmutableSet.of("url")));

            // The canonical PropInfo name URL of the registered key "url" is a key too.
            assertEquals(List.of("url", "URL"), CassandraExecutorBase.canonicalKeyPropNames(AcronymGetterKeyEntity.class));
            assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNames(AcronymGetterKeyEntity.class)));
            assertThrows(IllegalArgumentException.class,
                    () -> fixture.executor.prepareUpdate(AcronymGetterKeyEntity.class, Map.of("URL", "x"), Filters.eq("label", "q")));

            // A batch-update row keyed by that canonical name finds the key (it failed with "Missing required key property: url").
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

            // The other way round: registered through registerKeys the key name is the property name URL, and a row (or an
            // update) naming it "url" still means that key.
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

    @Test
    public void testPrecomputedBeanRowMapperMapsRowWithOtherColumnDefinitionsByName() {
        try (Fixture fixture = new Fixture(new String[] { "id" }, DataTypes.INT)) {
            final com.landawn.abacus.util.function.Function<Row, IdNameBean> mapper = fixture.executor.createRowMapper(IdNameBean.class);
            final Row first = rows(new String[] { "id", "name" }, new DataType[] { DataTypes.INT, DataTypes.TEXT }, new Object[][] { { 1, "Ada" } }).one();
            // Another ColumnDefinitions instance with the columns in another order: mapped by its own column names, not by the
            // first row's column indexes.
            final Row second = rows(new String[] { "name", "id" }, new DataType[] { DataTypes.TEXT, DataTypes.INT }, new Object[][] { { "Grace", 2 } }).one();

            final IdNameBean firstBean = mapper.apply(first);
            assertEquals(1, firstBean.getId());
            assertEquals("Ada", firstBean.getName());

            final IdNameBean secondBean = mapper.apply(second);
            assertEquals(2, secondBean.getId());
            assertEquals("Grace", secondBean.getName());
        }
    }

    // g3: a single (non-collection) column read into a parameterized collection or object-array property is its only element,
    // converted as a scalar property of the element type is, on the Dataset, toEntity and toList paths alike; a null column stays null.
    // Columns: name, CQL type, driver value, expected property value.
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

        final Object[][] rowValues = { values, new Object[count] };
        final com.landawn.abacus.parser.ParserUtil.BeanInfo beanInfo = com.landawn.abacus.parser.ParserUtil.getBeanInfo(SingleElementBean.class);
        final var dataset = CassandraExecutor.extractData(rows(names, types, rowValues), SingleElementBean.class);
        final ResultSet entityRows = rows(names, types, rowValues);
        final SingleElementBean entity = CassandraExecutor.toEntity(entityRows.one(), SingleElementBean.class);
        final SingleElementBean nullEntity = CassandraExecutor.toEntity(entityRows.one(), SingleElementBean.class);
        final List<SingleElementBean> listed = CassandraExecutor.toList(rows(names, types, rowValues), SingleElementBean.class);
        final List<org.junit.jupiter.api.function.Executable> checks = new ArrayList<>();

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

            if (expected instanceof final java.util.Collection<?> expectedCollection && !expectedCollection.isEmpty()) {
                // Element types too: the earlier code's Dataset held an Integer in a List<String>.
                assertInstanceOf(expectedCollection.iterator().next().getClass(), ((java.util.Collection<?>) actual).iterator().next(), message);
            }
        }
    }

    @Test
    public void testIntColumnIntoListOfStringPropertyAgreesOnDatasetAndEntityPaths() {
        // Before the fix: the Dataset held [3] (an Integer, via decodeValue's raw-class N.convert) where toEntity held ["3"].
        assertSingleElementColumns("tags", DataTypes.INT, 3, List.of("3"));
    }

    @Test
    public void testTimestampColumnIntoLocalDateTimeArrayListOrSetPropertyMatchesScalarPath() {
        // Before the fix: a timestamp's Instant into a LocalDateTime[], List<LocalDateTime> or Set<LocalDateTime> failed with ParsingException
        // on both paths. The element is converted as the scalar LocalDateTime property is: in the JVM default zone.
        final Instant instant = Instant.ofEpochMilli(1_746_094_530_123L);
        final LocalDateTime dateTime = LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
        assertSingleElementColumns("stamps", DataTypes.TIMESTAMP, instant, new LocalDateTime[] { dateTime }, "stampList", DataTypes.TIMESTAMP, instant,
                List.of(dateTime), "stampSet", DataTypes.TIMESTAMP, instant, Set.of(dateTime), "instants", DataTypes.TIMESTAMP, instant,
                new Instant[] { instant },
                // The scalar property, unchanged.
                "stamp", DataTypes.TIMESTAMP, instant, dateTime);
    }

    @Test
    public void testDateColumnIntoLocalDateTimeArrayPropertyIsStartOfDay() {
        // Before the fix: N.convert parsed the date-only text as a date-time (DateTimeParseException) on both paths.
        final java.time.LocalDate day = java.time.LocalDate.of(2024, 2, 29);
        assertSingleElementColumns("dayStarts", DataTypes.DATE, day, new LocalDateTime[] { day.atStartOfDay() }, "days", DataTypes.DATE, day,
                new java.time.LocalDate[] { day },
                // The scalar properties, unchanged.
                "dayStart", DataTypes.DATE, day, day.atStartOfDay(), "day", DataTypes.DATE, day, day);
    }

    @Test
    public void testInetTimeAndTextColumnsIntoSingleElementContainersMatchScalarPathAndTextIsUnchanged() throws Exception {
        final java.time.LocalTime time = java.time.LocalTime.of(1, 2, 3, 456_789_000);
        assertSingleElementColumns("hosts", DataTypes.INET, InetAddress.getByAddress(new byte[] { 127, 0, 0, 1 }), new String[] { "127.0.0.1" }, "times",
                DataTypes.TIME, time, new java.time.LocalTime[] { time }, "time", DataTypes.TIME, time, time,
                // Text keeps N.convert's text-form conversion of the whole container.
                "texts", DataTypes.TEXT, "solo", List.of("solo"));
    }

    @Test
    public void testTextColumnIntoParameterizedCollectionPropertyAgreesOnDatasetAndEntityPaths() {
        // Before the fix: the Dataset converted text with the raw class (decodeValue): "[1, 2]" stayed whole in a List<Integer> and "RED" a String
        // in a List<SingleElementColor>, where toEntity parses the container's text form with the declared type.
        assertSingleElementColumns("listInt", DataTypes.TEXT, "[1, 2]", List.of(1, 2), "listEnum", DataTypes.TEXT, "RED", List.of(SingleElementColor.RED),
                // Unchanged: text into List<String>.
                "texts", DataTypes.TEXT, "solo", List.of("solo"));
    }

    // The value a column reads into on the Dataset path and on the toEntity path, as {dataset, entity}; a failure is its class.
    private static Object[] readBothWays(final String name, final DataType cqlType, final Object value) {
        final Object[] result = new Object[2];
        final String[] names = { name };
        final DataType[] types = { cqlType };
        final Object[][] rowValues = { { value } };

        try {
            result[0] = CassandraExecutor.extractData(rows(names, types, rowValues), UdtContainerBean.class).getColumn(name).get(0);
        } catch (final RuntimeException e) {
            result[0] = e.getClass();
        }

        try {
            final UdtContainerBean entity = CassandraExecutor.toEntity(rows(names, types, rowValues).one(), UdtContainerBean.class);
            result[1] = com.landawn.abacus.parser.ParserUtil.getBeanInfo(UdtContainerBean.class).getPropValue(entity, name);
        } catch (final RuntimeException e) {
            result[1] = e.getClass();
        }

        return result;
    }

    private static void assertReadsBothWays(final Object expected, final String name, final DataType cqlType, final Object value) {
        final Object[] actual = readBothWays(name, cqlType, value);

        for (int i = 0; i < 2; i++) {
            final String message = (i == 0 ? "Dataset " : "toEntity ") + name + " <- " + cqlType;

            if (expected instanceof final Object[] expectedArray) {
                assertInstanceOf(expectedArray.getClass(), actual[i], message);
                assertArrayEquals(expectedArray, (Object[]) actual[i], message);
            } else {
                assertEquals(expected, actual[i], message);
            }
        }
    }

    @Test
    public void testUdtAndTupleValuesIntoContainerPropertiesAgreeOnDatasetAndEntityPaths() {
        // g3: N.convert read a driver-4 UdtValue or TupleValue through its getters, so a Map property held {type=...} on both paths,
        // a bean property an empty bean, and toEntity failed with ParsingException for a List<String>, List<UdtAddr> or
        // Map<String, Object>[] property, while extractData kept the bare value in those and in an Object[] property. Both paths
        // now apply the same struct rules (see toStructValue), as the driver 3 executor does.
        final UserDefinedType udt = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "addr").withField("a", DataTypes.INT)
                .withField("b", DataTypes.TEXT)
                .build();
        final com.datastax.oss.driver.api.core.data.UdtValue udtValue = udt.newValue(1, "x");
        final com.datastax.oss.driver.api.core.type.TupleType tupleType = DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT);
        final com.datastax.oss.driver.api.core.data.TupleValue tuple = tupleType.newValue(1, "x");
        final UdtAddr addr = new UdtAddr(1, "x");
        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("a", 1);
        fields.put("b", "x");

        assertAll(
                // A UDT read into a map is its field map; into a bean, that bean; into text, its CQL literal.
                () -> assertReadsBothWays(fields, "mapObj", udt, udtValue), () -> assertReadsBothWays(Map.of("a", "1", "b", "x"), "mapStr", udt, udtValue),
                () -> assertReadsBothWays(addr, "addr", udt, udtValue), () -> assertReadsBothWays("{a:1,b:'x'}", "str", udt, udtValue),
                () -> assertReadsBothWays(udtValue, "obj", udt, udtValue),
                // A collection or object array holds it as its only element, converted by the same rules.
                () -> assertReadsBothWays(List.of(udtValue), "objList", udt, udtValue),
                () -> assertReadsBothWays(List.of("{a:1,b:'x'}"), "listStr", udt, udtValue),
                () -> assertReadsBothWays(List.of(addr), "beanList", udt, udtValue), () -> assertReadsBothWays(Set.of(addr), "beanSet", udt, udtValue),
                () -> assertReadsBothWays(List.of(addr), "beanColl", udt, udtValue),
                () -> assertReadsBothWays(new Object[] { udtValue }, "objArr", udt, udtValue),
                () -> assertReadsBothWays(new UdtAddr[] { addr }, "beanArr", udt, udtValue),
                () -> assertReadsBothWays(new Map[] { fields }, "mapArr", udt, udtValue),
                // A list<frozen<udt>> column: each element by the same rules.
                () -> assertReadsBothWays(List.of(addr, addr), "beanList", DataTypes.listOf(udt), List.of(udtValue, udtValue)),
                // A tuple: no field names, so a map or bean rejects it (as in the driver 3 executor); a list, an array or text holds it.
                () -> assertReadsBothWays(com.landawn.abacus.exception.ParsingException.class, "mapObj", tupleType, tuple),
                () -> assertReadsBothWays(com.landawn.abacus.exception.ParsingException.class, "addr", tupleType, tuple),
                () -> assertReadsBothWays(List.of(tuple), "objList", tupleType, tuple),
                () -> assertReadsBothWays(new Object[] { tuple }, "objArr", tupleType, tuple), () -> assertReadsBothWays("(1,'x')", "str", tupleType, tuple),
                () -> assertReadsBothWays(List.of("(1,'x')"), "listStr", tupleType, tuple),
                // NULL stays null.
                () -> assertReadsBothWays(null, "beanList", udt, null));
    }

    @Test
    public void testNestedUdtFieldInUdtFieldMapIsItsFieldMapAsOnTheBeanPath() {
        // A nested UDT field of a UDT read into a Map<String, Object> (raw Map, Optional of one) was left a raw UdtValue,
        // where a Map<String, Object> bean property of it is its field map (and the driver 3 executor gives one).
        final UserDefinedType inner = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "inner").withField("a", DataTypes.INT)
                .build();
        final UserDefinedType outer = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "outer").withField("a", DataTypes.INT)
                .withField("nested", inner)
                .withField("b", DataTypes.TEXT)
                .withField("t", DataTypes.TIME)
                .build();
        final java.time.LocalTime time = java.time.LocalTime.of(1, 2, 3);
        final com.datastax.oss.driver.api.core.data.UdtValue value = outer.newValue(1, inner.newValue(9), "x", time);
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
        texts.put("t", com.landawn.abacus.util.N.convert(time, String.class));

        assertAll(() -> assertReadsBothWays(fields, "mapObj", outer, value), () -> assertReadsBothWays(fields, "rawMap", outer, value),
                () -> assertReadsBothWays(java.util.Optional.of(fields), "optMap", outer, value), () -> assertReadsBothWays(texts, "mapStr", outer, value),
                () -> assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) readBothWays("mapObj", outer, value)[0]).get("nested")),
                // The bean path gives a Map<String, Object> property of the nested UDT the same field map.
                () -> assertReadsBothWays(new UdtOuter(1, nested, "x"), "outer", outer, value));
    }

    @Test
    public void testUdtsInsideCollectionFieldsOfUdtFieldMapAreFieldMaps() {
        // Under an Object (or undeclared) map value, no raw UdtValue may remain anywhere in a UDT's field map: the UDT
        // elements, keys and values of a list, set or map field and a UDT nested two levels deep are field maps too (LinkedHashMap),
        // as a nested UDT field is. A collection field without a UDT in its CQL type is not walked.
        final UserDefinedType inner = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "inner").withField("a", DataTypes.INT)
                .build();
        final UserDefinedType mid = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "mid").withField("inner", inner).build();
        final UserDefinedType holder = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "holder")
                .withField("l", DataTypes.listOf(inner))
                .withField("s", DataTypes.setOf(inner))
                .withField("m", DataTypes.mapOf(DataTypes.TEXT, inner))
                .withField("deep", mid)
                .withField("nums", DataTypes.listOf(DataTypes.INT))
                .build();
        final List<Integer> nums = List.of(1, 2);
        final com.datastax.oss.driver.api.core.data.UdtValue value = holder.newValue(List.of(inner.newValue(9), inner.newValue(8)), Set.of(inner.newValue(9)),
                Map.of("k", inner.newValue(7)), mid.newValue(inner.newValue(6)), nums);
        final Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("l", List.of(Map.of("a", 9), Map.of("a", 8)));
        fields.put("s", Set.of(Map.of("a", 9)));
        fields.put("m", Map.of("k", Map.of("a", 7)));
        fields.put("deep", Map.of("inner", Map.of("a", 6)));
        fields.put("nums", nums);

        assertAll(() -> assertReadsBothWays(fields, "mapObj", holder, value), () -> assertReadsBothWays(fields, "rawMap", holder, value),
                () -> assertReadsBothWays(java.util.Optional.of(fields), "optMap", holder, value), () -> {
                    final Map<?, ?> map = (Map<?, ?>) readBothWays("mapObj", holder, value)[0];
                    assertInstanceOf(LinkedHashMap.class, ((List<?>) map.get("l")).get(0));
                    assertInstanceOf(java.util.LinkedHashSet.class, map.get("s"));
                    assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) map.get("m")).get("k"));
                    assertInstanceOf(LinkedHashMap.class, ((Map<?, ?>) map.get("deep")).get("inner"));
                });
    }

    @Test
    public void testUdtCollectionFieldsInTextValuedUdtFieldMapAreTheirCqlLiterals() {
        // A collection field holding UDTs of a UDT read into a Map<String, String> failed with ParsingException (its raw
        // UdtValue elements reached the String conversion); it is its CQL literal, as a nested UDT field is ("{a:5}").
        final UserDefinedType inner = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "inner").withField("a", DataTypes.INT)
                .build();
        final UserDefinedType holder = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "holder")
                .withField("l", DataTypes.listOf(inner))
                .withField("s", DataTypes.setOf(inner))
                .withField("m", DataTypes.mapOf(DataTypes.TEXT, inner))
                .withField("ll", DataTypes.listOf(DataTypes.listOf(inner)))
                .withField("n", inner)
                .build();
        final com.datastax.oss.driver.api.core.data.UdtValue holderValue = holder.newValue(List.of(inner.newValue(9), inner.newValue(8)),
                Set.of(inner.newValue(9)), Map.of("k", inner.newValue(7)), List.of(List.of(inner.newValue(6))), inner.newValue(5));

        final Object[] texts = readBothWays("mapStr", holder, holderValue);

        assertAll(() -> assertInstanceOf(Map.class, texts[0], String.valueOf(texts[0])), () -> assertEquals(texts[0], texts[1]),
                () -> assertEquals("[{a:9},{a:8}]", ((Map<?, ?>) texts[0]).get("l")), () -> assertEquals("{{a:9}}", ((Map<?, ?>) texts[0]).get("s")),
                () -> assertEquals("{'k':{a:7}}", ((Map<?, ?>) texts[0]).get("m")), () -> assertEquals("[[{a:6}]]", ((Map<?, ?>) texts[0]).get("ll")),
                () -> assertEquals("{a:5}", ((Map<?, ?>) texts[0]).get("n")));
    }

    @Test
    public void testTextValuedUdtFieldMapFormatsTupleElementsAndElementsOfARegisteredUdtCodec() {
        // A list<frozen<tuple>> field of a UDT read into a Map<String, String> failed with ParsingException (tuples were not
        // formatted); it is its CQL literal, as a tuple field is.
        final com.datastax.oss.driver.api.core.type.TupleType tupleType = DataTypes.tupleOf(DataTypes.INT, DataTypes.TEXT);
        final UserDefinedType tupleHolder = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "tholder")
                .withField("lt", DataTypes.listOf(tupleType))
                .withField("t", tupleType)
                .build();
        final com.datastax.oss.driver.api.core.data.TupleValue tuple = tupleType.newValue(1, "x");
        final Object[] tupleTexts = readBothWays("mapStr", tupleHolder, tupleHolder.newValue(List.of(tuple), tuple));

        assertAll(() -> assertInstanceOf(Map.class, tupleTexts[0], String.valueOf(tupleTexts[0])), () -> assertEquals(tupleTexts[0], tupleTexts[1]),
                () -> assertEquals("[(1,'x')]", ((Map<?, ?>) tupleTexts[0]).get("lt")), () -> assertEquals("(1,'x')", ((Map<?, ?>) tupleTexts[0]).get("t")));

        // With a UDTCodec<UdtAddr> registered for addr, the driver decodes a list<frozen<addr>> field as a List<UdtAddr>, which
        // the literal formatting cast to UdtValue (CodecRegistry.DEFAULT's codec): ClassCastException for the whole row. Such
        // elements take the ordinary text conversion; UdtValue elements of an unregistered UDT are still formatted, with the
        // registry of the value that holds them.
        final CodecRegistry registry = new DefaultCodecRegistry("r4-text-udt-field-map");
        final AttachmentPoint attachmentPoint = new AttachmentPoint() {
            @Override
            public ProtocolVersion getProtocolVersion() {
                return ProtocolVersion.V4;
            }

            @Override
            public CodecRegistry getCodecRegistry() {
                return registry;
            }
        };
        final UserDefinedType addrType = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "addr").withField("a", DataTypes.INT)
                .withField("b", DataTypes.TEXT)
                .build();
        addrType.attach(attachmentPoint);
        ((DefaultCodecRegistry) registry).register(CassandraExecutor.UDTCodec.create(addrType, UdtAddr.class));
        final UserDefinedType inner = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "inner").withField("a", DataTypes.INT)
                .build();
        final UserDefinedType holder = new com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder("ks", "holder")
                .withField("l", DataTypes.listOf(addrType))
                .withField("i", DataTypes.listOf(inner))
                .build();
        holder.attach(attachmentPoint);
        final com.datastax.oss.driver.api.core.data.UdtValue holderValue = holder.newValue()
                .setList(0, List.of(new UdtAddr(9, "y")), UdtAddr.class)
                .setList(1, List.of(inner.newValue(5)), com.datastax.oss.driver.api.core.data.UdtValue.class);
        assertInstanceOf(UdtAddr.class, ((List<?>) holderValue.getObject(0)).get(0));

        final Object[] texts = readBothWays("mapStr", holder, holderValue);

        assertAll(() -> assertInstanceOf(Map.class, texts[0], String.valueOf(texts[0])), () -> assertEquals(texts[0], texts[1]),
                () -> assertEquals(com.landawn.abacus.util.N.convert(List.of(new UdtAddr(9, "y")), String.class), ((Map<?, ?>) texts[0]).get("l")),
                () -> assertEquals("[{a:5}]", ((Map<?, ?>) texts[0]).get("i")));
    }

    @Test
    @SuppressWarnings("rawtypes")
    public void testRowMappersReadRowWithOtherColumnDefinitionsByItsOwnColumns() {
        // The Map row mapper resolved the column names from the result set's ColumnDefinitions by index, so a row with other
        // definitions (another column order, fewer columns) was read under the wrong names ({name=2, id=Grace}) or failed with
        // IndexOutOfBoundsException; the Object[] and List mappers used that column count, so a narrower row failed the same
        // way. Such a row is read by its own columns, as the bean mapper reads it.
        final ColumnDefinitions idName = rows(new String[] { "id", "name" }, new DataType[] { DataTypes.INT, DataTypes.TEXT }, new Object[0][])
                .getColumnDefinitions();
        final Row first = rows(new String[] { "id", "name" }, new DataType[] { DataTypes.INT, DataTypes.TEXT }, new Object[][] { { 1, "Ada" } }).one();
        final Row reordered = rows(new String[] { "name", "id" }, new DataType[] { DataTypes.TEXT, DataTypes.INT }, new Object[][] { { "Grace", 2 } }).one();
        final Row narrower = rows(new String[] { "id" }, new DataType[] { DataTypes.INT }, new Object[][] { { 3 } }).one();
        when(first.getColumnDefinitions()).thenReturn(idName);

        final ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getColumnDefinitions()).thenReturn(idName);
        when(resultSet.iterator()).thenAnswer(inv -> List.of(first, reordered, narrower).iterator());

        final List<Map> maps = CassandraExecutor.toList(resultSet, Map.class);

        assertEquals(List.of(Map.of("id", 1, "name", "Ada"), Map.of("id", 2, "name", "Grace"), Map.of("id", 3)), maps);

        final List<Object[]> arrays = CassandraExecutor.toList(resultSet, Object[].class);
        assertEquals(3, arrays.size());
        assertArrayEquals(new Object[] { 1, "Ada" }, arrays.get(0));
        assertArrayEquals(new Object[] { "Grace", 2 }, arrays.get(1));
        assertArrayEquals(new Object[] { 3 }, arrays.get(2));

        assertEquals(List.of(List.of(1, "Ada"), List.of("Grace", 2), List.of(3)), CassandraExecutor.toList(resultSet, List.class));

        // The single-value mapper: a row with other definitions is read by its own columns too, so a wider one is rejected
        // (it was read as its first column).
        final ColumnDefinitions nameOnly = rows(new String[] { "name" }, new DataType[] { DataTypes.TEXT }, new Object[0][]).getColumnDefinitions();
        final Row single = rows(new String[] { "name" }, new DataType[] { DataTypes.TEXT }, new Object[][] { { "Ada" } }).one();
        when(single.getColumnDefinitions()).thenReturn(nameOnly);
        final Row otherSingle = rows(new String[] { "name" }, new DataType[] { DataTypes.TEXT }, new Object[][] { { "Grace" } }).one();
        final ResultSet singleColumn = mock(ResultSet.class);
        when(singleColumn.getColumnDefinitions()).thenReturn(nameOnly);
        when(singleColumn.iterator()).thenAnswer(inv -> List.of(single, otherSingle).iterator());
        assertEquals(List.of("Ada", "Grace"), CassandraExecutor.toList(singleColumn, String.class));

        final ResultSet wider = mock(ResultSet.class);
        when(wider.getColumnDefinitions()).thenReturn(nameOnly);
        when(wider.iterator()).thenAnswer(inv -> List.of(single, reordered).iterator());
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutor.toList(wider, String.class));
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void testRowMappersKeepTheFastPathForAPageWithEqualButDistinctColumnDefinitions() {
        // Driver 4 builds new ColumnDefinitions for every response carrying result metadata, so each later page of a non-prepared
        // statement holds an equal but distinct instance. Such a page is compared once (one get(i) per column) and its rows stay
        // on the mapper's own path, not the per-row path (toMap/readRow/toEntity read the definitions for every row); a page
        // with other columns is still read by its own.
        final String[] names = { "id", "name" };
        final DataType[] types = { DataTypes.INT, DataTypes.TEXT };
        final List<Object> expectedMaps = List.of(Map.of("id", 1, "name", "Ada"), Map.of("id", 2, "name", "Bo"), Map.of("id", 3, "name", "Cy"),
                Map.of("id", 4, "name", "Di"), Map.of("id", 5, "name", "Grace"));

        for (final Class<?> target : List.of(Map.class, Object[].class, List.class, IdNameBean.class)) {
            final ColumnDefinitions page1 = rows(names, types, new Object[0][]).getColumnDefinitions();
            final ColumnDefinitions page2 = rows(names, types, new Object[0][]).getColumnDefinitions();
            final List<Row> rowList = new ArrayList<>();

            for (final Object[] values : new Object[][] { { 1, "Ada" }, { 2, "Bo" }, { 3, "Cy" }, { 4, "Di" } }) {
                final Row row = rows(names, types, new Object[][] { values }).one();
                when(row.getColumnDefinitions()).thenReturn((Integer) values[0] == 1 ? page1 : page2);
                rowList.add(row);
            }

            rowList.add(rows(new String[] { "name", "id" }, new DataType[] { DataTypes.TEXT, DataTypes.INT }, new Object[][] { { "Grace", 5 } }).one());

            final ResultSet resultSet = mock(ResultSet.class);
            when(resultSet.getColumnDefinitions()).thenReturn(page1);
            when(resultSet.iterator()).thenAnswer(inv -> rowList.iterator());
            org.mockito.Mockito.clearInvocations(page2);

            final List<?> result = CassandraExecutor.toList(resultSet, target);

            org.mockito.Mockito.verify(page2, org.mockito.Mockito.times(2)).get(org.mockito.ArgumentMatchers.anyInt());
            org.mockito.Mockito.verify(page2, org.mockito.Mockito.times(1)).size();
            assertEquals(5, result.size(), target.getSimpleName());

            for (int i = 0; i < 5; i++) {
                final Map<?, ?> expected = (Map<?, ?>) expectedMaps.get(i);
                final Object actual = result.get(i);

                if (target == IdNameBean.class) {
                    assertEquals(expected.get("id"), ((IdNameBean) actual).getId(), target.getSimpleName() + " " + i);
                    assertEquals(expected.get("name"), ((IdNameBean) actual).getName(), target.getSimpleName() + " " + i);
                } else if (target == Map.class) {
                    assertEquals(expected, actual, target.getSimpleName() + " " + i);
                } else {
                    final List<Object> values = target == List.class ? (List<Object>) actual : Arrays.asList((Object[]) actual);
                    final List<Object> expectedValues = i == 4 ? List.of("Grace", 5) : List.of(expected.get("id"), expected.get("name"));
                    assertEquals(expectedValues, values, target.getSimpleName() + " " + i);
                }
            }
        }
    }

    @Test
    public void testTimestampColumnAndUdtFieldRejectTheSameLossyNumbers() {
        // A number bound to a timestamp column is epoch milliseconds through longValue(): 1.5 was bound as 1 ms, NaN as the
        // epoch, 1e30 (and Infinity) saturated to Long.MAX_VALUE ms and a huge BigInteger wrapped around. The column path now
        // rejects them (IllegalArgumentException), as a timestamp UDT field does (CodecNotFoundException; it accepted the
        // saturating and wrapping ones); a whole number of milliseconds still binds on both.
        final Object[] lossy = { 1.5d, -2.5f, Double.NaN, Double.POSITIVE_INFINITY, 1e30d, new java.math.BigDecimal("1.5"),
                new java.math.BigInteger("100000000000000000000000"), new java.math.BigDecimal("1e30"),
                // 2^63 is one past Long.MAX_VALUE yet equals (double) Long.MAX_VALUE: saturation must still be caught.
                0x1p63, (double) Long.MAX_VALUE, 0x1p63f,
                // 2^63 as a BigInteger is beyond the long range; a fractional abacus MutableDouble is still fractional.
                java.math.BigInteger.ONE.shiftLeft(63), com.landawn.abacus.util.MutableDouble.of(1.5) };
        // Long.MAX_VALUE / Long.MIN_VALUE (sentinel timestamps) are exact epoch milliseconds; comparing them through doubleValue()
        // rounded Long.MAX_VALUE to 2^63 and rejected it.
        final Object[] whole = { 2.0d, 7L, 9, new java.math.BigDecimal("2.000"), new java.math.BigInteger("11"), Long.MAX_VALUE, Long.MIN_VALUE,
                java.math.BigInteger.valueOf(Long.MAX_VALUE), java.math.BigDecimal.valueOf(Long.MAX_VALUE), java.math.BigInteger.valueOf(Long.MIN_VALUE) };

        try (Fixture fixture = new Fixture(new String[] { "ts" }, DataTypes.TIMESTAMP)) {
            for (final Object value : lossy) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> fixture.executor.execute("UPDATE events SET ts = ? WHERE id = 1", value), String.valueOf(value));
                assertTrue(e.getMessage().contains("without changing it"), e.getMessage());
            }

            assertTrue(fixture.binds.isEmpty(), String.valueOf(fixture.binds));

            for (final Object value : whole) {
                fixture.executor.execute("UPDATE events SET ts = ? WHERE id = 1", value);
            }

            assertEquals(Arrays.stream(whole).map(value -> Instant.ofEpochMilli(((Number) value).longValue())).toList(),
                    fixture.binds.stream().map(bind -> bind[0]).toList());
        }

        final CodecRegistry registry = new DefaultCodecRegistry("r4-udt-ts");
        final UserDefinedType udt = new DefaultUserDefinedType(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("ts_udt"), false,
                List.of(CqlIdentifier.fromInternal("ts")), List.of(DataTypes.TIMESTAMP), new AttachmentPoint() {
                    @Override
                    public ProtocolVersion getProtocolVersion() {
                        return ProtocolVersion.V4;
                    }

                    @Override
                    public CodecRegistry getCodecRegistry() {
                        return registry;
                    }
                });
        @SuppressWarnings("rawtypes")
        final CassandraExecutor.UDTCodec<Map> codec = CassandraExecutor.UDTCodec.create(udt, Map.class);

        for (final Object value : lossy) {
            final Map<String, Object> fields = new HashMap<>();
            fields.put("ts", value);
            assertThrows(CodecNotFoundException.class, () -> codec.encode(fields, ProtocolVersion.V4), String.valueOf(value));
        }

        for (final Object value : whole) {
            final Map<String, Object> fields = new HashMap<>();
            fields.put("ts", value);
            final Object decoded = codec.decode(codec.encode(fields, ProtocolVersion.V4), ProtocolVersion.V4).get("ts");
            assertEquals(Instant.ofEpochMilli(((Number) value).longValue()), decoded, String.valueOf(value));
        }

        // Empty text converts to no instant (null) and is written as NULL, as earlier versions wrote it and as the
        // same text binds NULL to a timestamp column; whitespace-only text is text the conversion rejects (as for a column, where it
        // is bound unchanged and reported by the driver), so it still fails with CodecNotFoundException.
        final Map<String, Object> emptyFields = new HashMap<>();
        emptyFields.put("ts", "");
        assertNull(codec.decode(codec.encode(emptyFields, ProtocolVersion.V4), ProtocolVersion.V4).get("ts"));

        final Map<String, Object> blankFields = new HashMap<>();
        blankFields.put("ts", "   ");
        assertThrows(CodecNotFoundException.class, () -> codec.encode(blankFields, ProtocolVersion.V4), "'   '");
    }

    @Test
    public void testObjectRowClassMapsSingleColumnRowToTheRowOnEveryPath() throws Exception {
        // A raw-row class (Object.class, a supertype of Row) is the row itself on every path, as toList documents and returns:
        // findFirst and stream read a one-column row as its column value ("Ada") in earlier versions.
        try (Fixture fixture = new Fixture(new String[0])) {
            when(fixture.session.execute(any(Statement.class)))
                    .thenAnswer(inv -> rows(new String[] { "name" }, new DataType[] { DataTypes.TEXT }, new Object[][] { { "Ada" } }));

            final Object first = fixture.executor.findFirst(Object.class, "SELECT name FROM users").orElseThrow();
            assertInstanceOf(Row.class, first);
            assertEquals("Ada", ((Row) first).getObject(0));

            try (Stream<Object> stream = fixture.executor.stream(Object.class, "SELECT name FROM users")) {
                assertInstanceOf(Row.class, stream.first().orElseThrow());
            }

            assertInstanceOf(Row.class, fixture.executor.list(Object.class, "SELECT name FROM users").get(0));
        }
    }

    @Test
    public void testBlobColumnReadIntoStringListIsItsBase64TextInDatasetAndEntity() {
        // extractData put the raw ByteBuffer into a List<String> property's column ([HeapByteBuffer] in earlier versions), where toEntity
        // holds the blob's base64 text: both hold ["AQI="].
        final String[] names = { "items" };
        final DataType[] types = { DataTypes.BLOB };
        final Object[][] values = { { java.nio.ByteBuffer.wrap(new byte[] { 1, 2 }) } };

        assertEquals(List.of("AQI="), CassandraExecutor.extractData(rows(names, types, values), ContainerConditionBean.class).getColumn("items").get(0));
        assertEquals(List.of("AQI="), CassandraExecutor.toEntity(rows(names, types, values).one(), ContainerConditionBean.class).getItems());
    }

    public enum SingleElementColor {
        RED, GREEN
    }

    private static ResultSet rows(final String[] names, final DataType[] types, final Object[][] values) {
        final ColumnDefinitions columns = mock(ColumnDefinitions.class);
        when(columns.size()).thenReturn(names.length);

        for (int i = 0; i < names.length; i++) {
            final ColumnDefinition column = mock(ColumnDefinition.class);
            when(columns.get(i)).thenReturn(column);
            when(column.getName()).thenReturn(CqlIdentifier.fromInternal(names[i]));
            when(column.getType()).thenReturn(types[i]);
        }

        final List<Row> rowList = Arrays.stream(values).map(rowValues -> {
            final Row row = mock(Row.class);
            when(row.getColumnDefinitions()).thenReturn(columns);

            for (int i = 0; i < rowValues.length; i++) {
                when(row.getObject(i)).thenReturn(rowValues[i]);
            }

            return row;
        }).toList();

        final ListIterator<Row> iterator = rowList.listIterator();
        final ResultSet result = mock(ResultSet.class);
        when(result.getColumnDefinitions()).thenReturn(columns);
        when(result.getAvailableWithoutFetching()).thenAnswer(inv -> rowList.size() - iterator.nextIndex());
        when(result.iterator()).thenReturn(iterator);
        when(result.one()).thenAnswer(inv -> iterator.hasNext() ? iterator.next() : null);
        when(result.all()).thenAnswer(inv -> {
            final List<Row> remaining = new ArrayList<>();
            while (iterator.hasNext()) {
                remaining.add(iterator.next());
            }
            return remaining;
        });
        return result;
    }

    private static final class Fixture implements AutoCloseable {
        final CqlSession session = mock(CqlSession.class);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        final List<Object[]> binds = new ArrayList<>();
        final CassandraExecutor executor;

        Fixture(final String[] variableNames, final DataType... variableTypes) {
            final DriverContext context = mock(DriverContext.class);
            when(session.getContext()).thenReturn(context);
            when(context.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);

            final ColumnDefinitions variables = mock(ColumnDefinitions.class);
            when(variables.size()).thenReturn(variableNames.length);

            for (int i = 0; i < variableNames.length; i++) {
                final ColumnDefinition variable = mock(ColumnDefinition.class);
                when(variables.get(i)).thenReturn(variable);
                when(variable.getName()).thenReturn(CqlIdentifier.fromInternal(variableNames[i]));
                when(variable.getType()).thenReturn(variableTypes[i]);
            }

            when(prepared.getVariableDefinitions()).thenReturn(variables);
            when(prepared.bind(any(Object[].class))).thenAnswer(inv -> {
                binds.add(((Object[]) inv.getRawArguments()[0]).clone());
                return mock(BoundStatement.class);
            });
            when(session.prepare(anyString())).thenReturn(prepared);
            when(session.execute(any(Statement.class))).thenReturn(mock(ResultSet.class));
            executor = new CassandraExecutor(session);
        }

        @Override
        public void close() {
            executor.close();
        }
    }

    public static class AcronymKeyEntity {
        @Id
        private String urlId;
        private String label;

        public String getURLId() {
            return urlId;
        }

        public void setURLId(final String urlId) {
            this.urlId = urlId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class RegisteredAcronymEntity {
        private String urlId;
        private String label;

        public String getURLId() {
            return urlId;
        }

        public void setURLId(final String urlId) {
            this.urlId = urlId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class RichTargetBean {
        private List<Long> longList;
        private Map<String, Long> longMap;
        private Long[] longArray;
        private java.util.Optional<LocalDateTime> createdAt = java.util.Optional.empty();
        private Nullable<String> host = Nullable.empty();
        private Holder<List<Long>> holderList = Holder.of(null);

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

    public static class CollidingAcronymKeyEntity {
        private String URL; //NOSONAR
        public String url; //NOSONAR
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

    /** The getter-backed {@code userID} (getter {@code getUserId()}, derived name {@code userId}) beside a field-only {@code userId}. */
    public static class CollidingMismatchedKeyEntity {
        private Integer userID; //NOSONAR
        public String userId; //NOSONAR

        public Integer getUserId() {
            return userID;
        }

        public void setUserId(final Integer userId) {
            userID = userId;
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

    public static class IdNameBean {
        private Integer id;
        private String name;

        public Integer getId() {
            return id;
        }

        public void setId(final Integer id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class ContainerConditionBean {
        private List<String> items;

        public List<String> getItems() {
            return items;
        }

        public void setItems(final List<String> items) {
            this.items = items;
        }
    }

    public static class SingleElementBean {
        private List<String> tags;
        private LocalDateTime[] stamps;
        private List<LocalDateTime> stampList;
        private Set<LocalDateTime> stampSet;
        private Instant[] instants;
        private LocalDateTime stamp;
        private LocalDateTime[] dayStarts;
        private java.time.LocalDate[] days;
        private LocalDateTime dayStart;
        private java.time.LocalDate day;
        private String[] hosts;
        private java.time.LocalTime[] times;
        private java.time.LocalTime time;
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

        public java.time.LocalDate[] getDays() {
            return days;
        }

        public void setDays(final java.time.LocalDate[] days) {
            this.days = days;
        }

        public LocalDateTime getDayStart() {
            return dayStart;
        }

        public void setDayStart(final LocalDateTime dayStart) {
            this.dayStart = dayStart;
        }

        public java.time.LocalDate getDay() {
            return day;
        }

        public void setDay(final java.time.LocalDate day) {
            this.day = day;
        }

        public String[] getHosts() {
            return hosts;
        }

        public void setHosts(final String[] hosts) {
            this.hosts = hosts;
        }

        public java.time.LocalTime[] getTimes() {
            return times;
        }

        public void setTimes(final java.time.LocalTime[] times) {
            this.times = times;
        }

        public java.time.LocalTime getTime() {
            return time;
        }

        public void setTime(final java.time.LocalTime time) {
            this.time = time;
        }

        public List<String> getTexts() {
            return texts;
        }

        public void setTexts(final List<String> texts) {
            this.texts = texts;
        }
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
            return obj instanceof final UdtAddr other && java.util.Objects.equals(a, other.a) && java.util.Objects.equals(b, other.b);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hash(a, b);
        }

        @Override
        public String toString() {
            return "UdtAddr(" + a + ", " + b + ")";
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
            return obj instanceof final UdtOuter other && java.util.Objects.equals(a, other.a) && java.util.Objects.equals(nested, other.nested)
                    && java.util.Objects.equals(b, other.b);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hash(a, nested, b);
        }

        @Override
        public String toString() {
            return "UdtOuter(" + a + ", " + nested + ", " + b + ")";
        }
    }

    public static class UdtContainerBean {
        private @SuppressWarnings("rawtypes") Map rawMap;
        private java.util.Optional<Map<String, Object>> optMap;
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
        private java.util.Collection<UdtAddr> beanColl;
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

        public java.util.Collection<UdtAddr> getBeanColl() {
            return beanColl;
        }

        public void setBeanColl(final java.util.Collection<UdtAddr> beanColl) {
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

        public java.util.Optional<Map<String, Object>> getOptMap() {
            return optMap;
        }

        public void setOptMap(final java.util.Optional<Map<String, Object>> optMap) {
            this.optMap = optMap;
        }

        public UdtOuter getOuter() {
            return outer;
        }

        public void setOuter(final UdtOuter outer) {
            this.outer = outer;
        }
    }
}
