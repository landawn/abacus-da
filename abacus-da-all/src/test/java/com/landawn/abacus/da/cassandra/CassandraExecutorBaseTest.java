/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.Deque;
import java.util.HashMap;
import java.util.Hashtable;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.datastax.driver.core.LocalDate;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.context.DriverContext;
import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.internal.core.cql.SinglePageResultSet;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.DottedPaths;
import com.landawn.abacus.da.entity.Users;
import com.landawn.abacus.exception.DuplicateResultException;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.Criteria;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.ContinuableFuture;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Tuple;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.u.OptionalBoolean;
import com.landawn.abacus.util.u.OptionalByte;
import com.landawn.abacus.util.u.OptionalChar;
import com.landawn.abacus.util.u.OptionalDouble;
import com.landawn.abacus.util.u.OptionalFloat;
import com.landawn.abacus.util.u.OptionalInt;
import com.landawn.abacus.util.u.OptionalLong;
import com.landawn.abacus.util.u.OptionalShort;
import com.landawn.abacus.util.stream.Stream;

public class CassandraExecutorBaseTest extends CassandraExecutorBaseTestSupport {

    // ---- valueClassName & shared static mappers ----

    @Test
    public void valueClassNameNamesInternalJdkCollectionsByInterface() {
        assertEquals("List", CassandraExecutorBase.valueClassName(List.of(1, 2)));
        assertEquals("List", CassandraExecutorBase.valueClassName(Collections.unmodifiableList(new ArrayList<>())));
        assertEquals("Set", CassandraExecutorBase.valueClassName(Set.of(1)));
        assertEquals("Map", CassandraExecutorBase.valueClassName(Map.of("a", 1)));
        assertEquals("Collection", CassandraExecutorBase.valueClassName(Map.of("a", 1).values()));

        assertEquals("ArrayList", CassandraExecutorBase.valueClassName(new ArrayList<>()));
        assertEquals("String", CassandraExecutorBase.valueClassName("x"));
        assertEquals("Integer", CassandraExecutorBase.valueClassName(1));
    }

    @Test
    public void sharedMappersCollapsePresentNullToPrimitiveDefault() {
        assertEquals(0L, CassandraExecutorBase.long_secondMapper.apply(Nullable.of((Long) null)).longValue());
        assertEquals(0L, CassandraExecutorBase.long_secondMapper.apply(Nullable.<Long> empty()).longValue());
        assertEquals(7L, CassandraExecutorBase.long_secondMapper.apply(Nullable.of(7L)).longValue());

        final OptionalBoolean presentNull = CassandraExecutorBase.boolean_mapper.apply(Nullable.of((Boolean) null));
        assertTrue(presentNull.isPresent());
        assertEquals(false, presentNull.get());
        assertTrue(CassandraExecutorBase.boolean_mapper.apply(Nullable.<Boolean> empty()).isEmpty());

        final OptionalLong presentNullLong = CassandraExecutorBase.long_mapper.apply(Nullable.of((Long) null));
        assertTrue(presentNullLong.isPresent());
        assertEquals(0L, presentNullLong.get());
        assertTrue(CassandraExecutorBase.long_mapper.apply(Nullable.<Long> empty()).isEmpty());
        assertTrue(CassandraExecutorBase.exists_mapper.apply(Arrays.asList(new Object())));
        assertFalse(CassandraExecutorBase.exists_mapper.apply(new ArrayList<>()));
    }

    // ---- udtBeanBinding ----

    @Test
    public void udtBeanBindingCachesRawClassStronglyAndReusesBinding() {
        final Object driverType = new Object();
        final var first = CassandraExecutorBase.udtBeanBinding(KeyColumnBean.class, driverType, dt -> List.of("user_id", "display_name"));
        final var second = CassandraExecutorBase.udtBeanBinding(KeyColumnBean.class, driverType, dt -> List.of("user_id", "display_name"));
        assertSame(first, second);
        assertEquals("userId", first.property(0).name);
        assertEquals("displayName", first.property(1).name);
    }

    @Test
    public void driverDefinitionsWithDifferentFieldOrderKeepIndependentMappings() {
        final Object first = new Object();
        final Object other = new Object();
        final var binding = CassandraExecutorBase.udtBeanBinding(Projection.class, first, ignored -> List.of("name", "unknown"));
        final var reordered = CassandraExecutorBase.udtBeanBinding(Projection.class, other, ignored -> List.of("unknown", "name"));

        assertEquals("name", binding.property(0).name);
        assertNull(reordered.property(0));
        assertSame(binding, CassandraExecutorBase.udtBeanBinding(Projection.class, first, ignored -> {
            throw new AssertionError("A repeated driver definition should reuse its resolved properties");
        }));
    }

    // ---- Constructor & positional SP scope ----

    @Test
    public void constructorRejectsUnsupportedNamingPolicy() {
        assertThrows(IllegalArgumentException.class, () -> new TestCassandraExecutor(NamingPolicy.NO_CHANGE));
    }

    @Test
    public void consumePositionalSpParametersReadsAndClearsAtomically() {
        assertFalse(CassandraExecutorBase.consumePositionalSpParameters());
        CassandraExecutorBase.withPositionalSpParameters(() -> {
            assertTrue(CassandraExecutorBase.consumePositionalSpParameters());
            assertFalse(CassandraExecutorBase.isPositionalSpParameters());
            assertFalse(CassandraExecutorBase.consumePositionalSpParameters());
            return null;
        });
        assertFalse(CassandraExecutorBase.isPositionalSpParameters());
    }

    @Test
    public void getAndGettMapThroughFetchOnlyOneOutsidePositionalSpScope() throws Exception {
        final ScopeProbeExecutor probe = new ScopeProbeExecutor();
        final AsyncCassandraExecutorBase<TestRow, TestResultSet, TestStatement, TestPreparedStatement, TestBatchType> async = new ScopeProbeAsync(probe);

        probe.gettLikeShippedExecutors(TestEntity.class, Filters.eq("id", 1L));
        async.gett(TestEntity.class, List.of("name"), Filters.eq("id", 1L)).get();
        async.get(TestEntity.class, List.of("name"), Filters.eq("id", 1L)).get();
        assertEquals(List.of("bind true", "map false", "bind true", "map false", "bind true", "map false"), probe.events);
        assertNull(positionalSpThreadLocal().get());
    }

    @Test
    public void conditionListAndQueryMapRowsOutsidePositionalSpScope() throws Exception {
        final ScopeProbeExecutor probe = new ScopeProbeExecutor();

        probe.list(TestEntity.class, Filters.eq("id", 1L));
        assertEquals(List.of("bind true", "map false"), probe.events);

        probe.events.clear();
        probe.list(TestEntity.class, List.of("name"), Filters.eq("id", 1L));
        assertEquals(List.of("bind true", "map false"), probe.events);

        probe.events.clear();
        probe.query(TestEntity.class, Filters.eq("id", 1L));
        assertEquals(List.of("bind true", "map false"), probe.events);

        probe.events.clear();
        probe.query(TestEntity.class, List.of("name"), Filters.eq("id", 1L));
        assertEquals(List.of("bind true", "map false"), probe.events);

        probe.events.clear();
        probe.list(TestEntity.class, "SELECT * FROM test_entity WHERE id = ?", List.of(1L));
        probe.query(TestEntity.class, "SELECT * FROM test_entity WHERE id = ?", List.of(1L));
        assertEquals(List.of("bind false", "map false", "bind false", "map false"), probe.events);
        assertNull(positionalSpThreadLocal().get());
    }

    @Test
    public void nestedCallDuringMappingAndMappingFailureKeepPositionalSpScopeConsistent() throws Exception {
        final ScopeProbeExecutor probe = new ScopeProbeExecutor();
        probe.duringMapping = () -> probe.list(TestEntity.class, Filters.eq("id", 2L));

        probe.list(TestEntity.class, Filters.eq("id", 1L));
        assertEquals(List.of("bind true", "map false", "bind true", "map false", "map-after-nested false"), probe.events);
        assertNull(positionalSpThreadLocal().get());

        probe.events.clear();
        final IllegalStateException boom = new IllegalStateException("boom");
        probe.mappingFailure = boom;
        assertSame(boom, assertThrows(IllegalStateException.class, () -> probe.list(TestEntity.class, Filters.eq("id", 1L))));
        assertEquals(List.of("bind true", "map false"), probe.events);
        assertNull(positionalSpThreadLocal().get());

        CassandraExecutorBase.withPositionalSpParameters(() -> {
            assertThrows(IllegalStateException.class, () -> CassandraExecutorBase.withoutPositionalSpParameters(() -> {
                assertFalse(CassandraExecutorBase.isPositionalSpParameters());
                throw boom;
            }));
            assertTrue(CassandraExecutorBase.isPositionalSpParameters());
            return null;
        });
        assertNull(positionalSpThreadLocal().get());

        assertEquals("x", CassandraExecutorBase.withoutPositionalSpParameters(() -> "x"));
        assertNull(positionalSpThreadLocal().get());
    }

    @Test
    public void asyncConditionListAndQueryMapRowsOutsidePositionalSpScope() throws Exception {
        final ScopeProbeExecutor probe = new ScopeProbeExecutor();
        final AsyncCassandraExecutorBase<TestRow, TestResultSet, TestStatement, TestPreparedStatement, TestBatchType> async = new ScopeProbeAsync(probe);

        async.list(TestEntity.class, Filters.eq("id", 1L)).get();
        async.query(TestEntity.class, Filters.eq("id", 1L)).get();
        assertEquals(List.of("bind true", "map false", "bind true", "map false"), probe.events);
        assertNull(positionalSpThreadLocal().get());
    }

    // ---- registerKeys, getKeyNames, getKeyNameSet & canonical key cache ----

    @Test
    @SuppressWarnings("deprecation")
    public void registerKeysStoresAndExposesKeyNames() {
        CassandraExecutorBase.registerKeys(TestEntity.class, Arrays.asList("id", "name"));

        ImmutableList<String> keyNames = CassandraExecutorBase.getKeyNames(TestEntity.class);
        assertTrue(keyNames.contains("id"));
        assertTrue(keyNames.contains("name"));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void registerKeysRejectsNullBlankAndNonBeanClass() {
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.registerKeys(TestEntity.class, Arrays.asList("id", null)));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.registerKeys(TestEntity.class, Arrays.asList("")));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.registerKeys(String.class, Arrays.asList("length")));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void registerKeysUnknownPropertyNameThrowsIllegalArgumentExceptionNamingKey() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutorBase.registerKeys(TestEntity.class, Arrays.asList("id", "noSuchProp")));

        assertTrue(e.getMessage().contains("noSuchProp"), e.getMessage());
        assertTrue(e.getMessage().contains(TestEntity.class.getCanonicalName()), e.getMessage());
        assertFalse(CassandraExecutorBase.entityKeyNamesMap.containsKey(TestEntity.class));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void registerKeysAcceptsPublicFieldKeyProperty() {
        try {
            CassandraExecutorBase.registerKeys(FieldKeyEntity.class, List.of("tenant_id", "userId"));
            CassandraExecutorBase.registerKeys(MixedKeyEntity.class, List.of("userId", "tenantId"));

            final FieldKeyEntity entity = new FieldKeyEntity();
            entity.tenantId = "t1";
            entity.userId = "u1";

            assertAll(() -> assertEquals(List.of("tenantId", "userId"), CassandraExecutorBase.getKeyNames(FieldKeyEntity.class)),
                    () -> assertEquals(List.of("userId", "tenantId"), CassandraExecutorBase.getKeyNames(MixedKeyEntity.class)),
                    () -> assertEquals(
                            "SELECT user_id AS \"userId\", tenant_id AS \"tenantId\", name AS \"name\" FROM field_key_rows"
                                    + " WHERE tenant_id = :tenantId AND user_id = :userId",
                            executor.exposedPrepareQuery(FieldKeyEntity.class, null, CassandraExecutorBase.entityToCondition(entity), 0).query()),
                    () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.registerKeys(FieldKeyEntity.class, List.of("nope"))),
                    () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.registerKeys(ColumnKeyEntity.class, List.of("acct"))),
                    () -> assertEquals(List.of("tenantId", "userId"), CassandraExecutorBase.getKeyNames(FieldKeyEntity.class)));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(FieldKeyEntity.class);
            CassandraExecutorBase.entityKeyNamesMap.remove(MixedKeyEntity.class);
            CassandraExecutorBase.entityKeyNamesMap.remove(ColumnKeyEntity.class);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void registerKeysPrefersFieldOnlyPropertyOverPrefixedGetter() {
        try {
            assertAll(() -> {
                CassandraExecutorBase.registerKeys(PrefixShadowKeyEntity.class, List.of("isActive", "haschildren"));
                assertEquals(List.of("isActive", "hasChildren"), CassandraExecutorBase.getKeyNames(PrefixShadowKeyEntity.class));
            }, () -> {
                CassandraExecutorBase.registerKeys(PrefixShadowKeyEntity.class, List.of("active", "children"));
                assertEquals(List.of("active", "children"), CassandraExecutorBase.getKeyNames(PrefixShadowKeyEntity.class));
            }, () -> {
                CassandraExecutorBase.registerKeys(MixedKeyEntity.class, List.of("getUserId"));
                assertEquals(List.of("userId"), CassandraExecutorBase.getKeyNames(MixedKeyEntity.class));
            }, () -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> CassandraExecutorBase.registerKeys(AliasKeyEntity.class, List.of("nm")));
                assertTrue(e.getMessage().startsWith("No readable property found for key name: nm"), e.getMessage());
            });
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(PrefixShadowKeyEntity.class);
            CassandraExecutorBase.entityKeyNamesMap.remove(MixedKeyEntity.class);
            CassandraExecutorBase.entityKeyNamesMap.remove(AliasKeyEntity.class);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void registerKeysTreatsAcronymGetterPropertiesAsGetterBacked() {
        try {
            assertAll(() -> {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> CassandraExecutorBase.registerKeys(AcronymKeyEntity.class, List.of("theId")));
                assertTrue(e.getMessage().startsWith("No readable property found for key name: theId"), e.getMessage());
            }, () -> assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.registerKeys(AcronymKeyEntity.class, List.of("link"))), () -> {
                CassandraExecutorBase.registerKeys(AcronymKeyEntity.class, List.of("URL", "ID"));
                assertEquals(List.of("URL", "ID"), CassandraExecutorBase.getKeyNames(AcronymKeyEntity.class));
                CassandraExecutorBase.registerKeys(AcronymKeyEntity.class, List.of("url", "id"));
                assertEquals(List.of("URL", "ID"), CassandraExecutorBase.getKeyNames(AcronymKeyEntity.class));
            }, () -> {
                assertEquals("userID", ParserUtil.getBeanInfo(MismatchedGetterKeyEntity.class).getPropInfo("userID").name);
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                        () -> CassandraExecutorBase.registerKeys(MismatchedGetterKeyEntity.class, List.of("theUser")));
                assertTrue(e.getMessage().startsWith("No readable property found for key name: theUser"), e.getMessage());
                assertNull(CassandraExecutorBase.withoutOwnGetter(MismatchedGetterKeyEntity.class,
                        ParserUtil.getBeanInfo(MismatchedGetterKeyEntity.class).getPropInfo("userID")));

                CassandraExecutorBase.registerKeys(MismatchedGetterKeyEntity.class, List.of("userID"));
                assertEquals(List.of("userID"), CassandraExecutorBase.getKeyNames(MismatchedGetterKeyEntity.class));
                CassandraExecutorBase.registerKeys(MismatchedGetterKeyEntity.class, List.of("userId"));
                assertEquals(List.of("userID"), CassandraExecutorBase.getKeyNames(MismatchedGetterKeyEntity.class));
            }, () -> {
                CassandraExecutorBase.registerKeys(CaseSiblingKeyEntity.class, List.of("ID"));
                assertEquals(List.of("ID"), CassandraExecutorBase.getKeyNames(CaseSiblingKeyEntity.class));
                CassandraExecutorBase.registerKeys(CaseSiblingKeyEntity.class, List.of("id"));
                assertEquals(List.of("id"), CassandraExecutorBase.getKeyNames(CaseSiblingKeyEntity.class));
            });
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(AcronymKeyEntity.class);
            CassandraExecutorBase.entityKeyNamesMap.remove(MismatchedGetterKeyEntity.class);
            CassandraExecutorBase.entityKeyNamesMap.remove(CaseSiblingKeyEntity.class);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void exactNameFieldOnlyPropertyWinsOverAcronymGetterOfSameDerivedName() throws Exception {
        final Method getURL = AcronymSiblingKeyEntity.class.getMethod("getURL");
        final Method getUserId = MismatchedSiblingKeyEntity.class.getMethod("getUserId");

        try {
            assertAll(() -> {
                final PropInfo propInfo = CassandraExecutorBase.fieldOnlyPropInfoShadowedByGetterAlias(AcronymSiblingKeyEntity.class, "url", getURL);
                assertEquals("url", propInfo == null ? null : propInfo.name);
                assertEquals(String.class, propInfo.clazz);
            }, () -> assertNull(CassandraExecutorBase.fieldOnlyPropInfoShadowedByGetterAlias(AcronymSiblingKeyEntity.class, "URL", getURL)),
                    () -> assertNull(CassandraExecutorBase.fieldOnlyPropInfoShadowedByGetterAlias(AcronymSiblingKeyEntity.class, "Url", getURL)), () -> {
                        CassandraExecutorBase.registerKeys(AcronymSiblingKeyEntity.class, List.of("url"));
                        assertEquals(List.of("url"), CassandraExecutorBase.getKeyNames(AcronymSiblingKeyEntity.class));
                        CassandraExecutorBase.registerKeys(AcronymSiblingKeyEntity.class, List.of("URL"));
                        assertEquals(List.of("URL"), CassandraExecutorBase.getKeyNames(AcronymSiblingKeyEntity.class));
                    }, () -> {
                        assertEquals("userId", Beans.getPropNameByMethod(getUserId));
                        final PropInfo propInfo = CassandraExecutorBase.fieldOnlyPropInfoShadowedByGetterAlias(MismatchedSiblingKeyEntity.class, "userId",
                                getUserId);
                        assertEquals("userId", propInfo == null ? null : propInfo.name);
                        assertEquals(String.class, propInfo.clazz);
                    }, () -> assertNull(CassandraExecutorBase.fieldOnlyPropInfoShadowedByGetterAlias(MismatchedSiblingKeyEntity.class, "userID", getUserId)),
                    () -> assertNull(CassandraExecutorBase.fieldOnlyPropInfoShadowedByGetterAlias(MismatchedSiblingKeyEntity.class, "UserId", getUserId)),
                    () -> {
                        CassandraExecutorBase.registerKeys(MismatchedSiblingKeyEntity.class, List.of("userId"));
                        assertEquals(List.of("userId"), CassandraExecutorBase.getKeyNames(MismatchedSiblingKeyEntity.class));
                        CassandraExecutorBase.registerKeys(MismatchedSiblingKeyEntity.class, List.of("userID"));
                        assertEquals(List.of("userID"), CassandraExecutorBase.getKeyNames(MismatchedSiblingKeyEntity.class));

                        final MismatchedSiblingKeyEntity entity = new MismatchedSiblingKeyEntity();
                        entity.setUserId(7);
                        entity.userId = "fieldVal";
                        assertEquals(Filters.eq("userID", 7), CassandraExecutorBase.entityToCondition(entity));
                    });
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(AcronymSiblingKeyEntity.class);
            CassandraExecutorBase.entityKeyNamesMap.remove(MismatchedSiblingKeyEntity.class);
        }
    }

    @Test
    public void getKeyNamesAndGetKeyNameSetReturnCachedValues() {
        final ImmutableList<String> firstList = CassandraExecutorBase.getKeyNames(TestEntity.class);
        final ImmutableList<String> secondList = CassandraExecutorBase.getKeyNames(TestEntity.class);
        assertNotNull(firstList);
        assertNotNull(secondList);
        assertEquals(firstList.size(), secondList.size());

        final Set<String> firstSet = CassandraExecutorBase.getKeyNameSet(TestEntity.class);
        final Set<String> secondSet = CassandraExecutorBase.getKeyNameSet(TestEntity.class);
        assertNotNull(firstSet);
        assertTrue(firstSet.contains("id"));
        assertEquals(firstSet.size(), secondSet.size());
    }

    @Test
    public void getKeyNamesReturnsListPublishedByWinningThread() throws Exception {
        final List<String> names = loadKeyNamesConcurrently(RaceKeyNamesEntity.class);
        assertEquals(List.of("id"), names);
    }

    @Test
    public void getKeyNameSetReturnsSetPublishedByWinningThread() throws Exception {
        CassandraExecutorBase.entityKeyNamesMap.remove(RaceKeyNameSetEntity.class);
        final int threads = 8;
        final CyclicBarrier start = new CyclicBarrier(threads);
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            final List<Future<Set<String>>> futures = new ArrayList<>(threads);

            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return CassandraExecutorBase.getKeyNameSet(RaceKeyNameSetEntity.class);
                }));
            }

            final Set<String> winner = futures.get(0).get(30, TimeUnit.SECONDS);

            for (final Future<Set<String>> future : futures) {
                assertSame(winner, future.get(30, TimeUnit.SECONDS));
            }

            assertEquals(Set.of("id"), winner);
            assertNull(CassandraExecutorBase.entityKeyNamesMap.get(RaceKeyNameSetEntity.class),
                    "An inferred key must not retain its class in the process-wide registry");
        } finally {
            pool.shutdownNow();
            CassandraExecutorBase.entityKeyNamesMap.remove(RaceKeyNameSetEntity.class);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void canonicalKeyNamesAreCachedAndFollowRegisterKeys() {
        try {
            seedKey(UrlKeyRow.class, "url");

            final List<String> first = CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class);
            assertEquals(List.of("url"), CassandraExecutorBase.getKeyNames(UrlKeyRow.class));
            assertEquals(List.of("url", "URL"), first);
            assertEquals(Set.of("url", "URL"), CassandraExecutorBase.canonicalKeyPropNameSet(UrlKeyRow.class));
            assertSame(first, CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class));
            assertSame(CassandraExecutorBase.canonicalKeyPropNameSet(UrlKeyRow.class), CassandraExecutorBase.canonicalKeyPropNameSet(UrlKeyRow.class));
            assertThrows(UnsupportedOperationException.class, () -> first.add("label"));
            assertThrows(UnsupportedOperationException.class, () -> CassandraExecutorBase.canonicalKeyPropNameSet(UrlKeyRow.class).add("label"));

            assertEquals(Set.of("label", "note"), Set.copyOf(CassandraExecutorBase.defaultUpdatePropNames(UrlKeyRow.class)));
            assertEquals("UPDATE url_key_row SET label = ?, note = ? WHERE url = ?", PSC.update(UrlKeyRow.class).where(Filters.eq("url", 1)).build().query());

            CassandraExecutorBase.registerKeys(UrlKeyRow.class, List.of("label"));
            assertEquals(List.of("label"), CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class));
            assertEquals(Set.of("label"), CassandraExecutorBase.canonicalKeyPropNameSet(UrlKeyRow.class));
            assertEquals(Set.of("URL", "note"), Set.copyOf(CassandraExecutorBase.defaultUpdatePropNames(UrlKeyRow.class)));
            assertEquals("UPDATE url_key_row SET url = ?, note = ? WHERE label = ?", PSC.update(UrlKeyRow.class).where(Filters.eq("label", 1)).build().query());

            CassandraExecutorBase.entityKeyNamesMap.remove(UrlKeyRow.class);
            assertEquals(List.of(), CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class));

            seedKey(UrlKeyRow.class, "url");
            final List<String> again = CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class);
            assertEquals(first, again);
            assertNotSame(first, again);
            assertSame(again, CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(UrlKeyRow.class);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void keyOfGetterSpelledDifferentlyFromFieldIsRegisteredUnderPropertyName() throws Exception {
        try {
            final String derived = Beans.getPropNameByMethod(MismatchedGetterKeyRow.class.getMethod("getUserId"));
            assertEquals("userId", derived);
            assertEquals("userID", ParserUtil.getBeanInfo(MismatchedGetterKeyRow.class).getPropInfo(derived).name);

            for (final String spelling : List.of("userID", "userId")) {
                CassandraExecutorBase.registerKeys(MismatchedGetterKeyRow.class, List.of(spelling));

                final List<String> keyNames = CassandraExecutorBase.getKeyNames(MismatchedGetterKeyRow.class);
                assertEquals(List.of("userID"), keyNames, spelling);
                assertSame(keyNames, CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterKeyRow.class), spelling);
                assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNames(MismatchedGetterKeyRow.class)));
                assertEquals("UPDATE mismatched_getter_key_row SET label = ? WHERE user_id = ?",
                        PSC.update(MismatchedGetterKeyRow.class).where(Filters.eq("userID", 1)).build().query());
            }

            seedKey(MismatchedGetterKeyRow.class, derived);

            final List<String> keyNames = CassandraExecutorBase.getKeyNames(MismatchedGetterKeyRow.class);
            final List<String> canonical = CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterKeyRow.class);
            assertEquals(List.of("userId"), keyNames);
            assertEquals(List.of("userId", "userID"), canonical);
            assertNotSame(keyNames, canonical);
            assertSame(canonical, CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterKeyRow.class));
            assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNames(MismatchedGetterKeyRow.class)));
            assertEquals("UPDATE mismatched_getter_key_row SET label = ? WHERE user_id = ?",
                    PSC.update(MismatchedGetterKeyRow.class).where(Filters.eq("userId", 1)).build().query());
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(MismatchedGetterKeyRow.class);
        }
    }

    @Test
    public void canonicalKeyNamesWithoutAnotherSpellingAreKeyNamesThemselves() {
        assertSame(CassandraExecutorBase.getKeyNames(IdRow.class), CassandraExecutorBase.canonicalKeyPropNames(IdRow.class));
        assertEquals(List.of("id"), CassandraExecutorBase.canonicalKeyPropNames(IdRow.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.canonicalKeyPropNames(null));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void namedKeysResolveAliasesOfRegistrationAndPreservePositionalOrder() {
        final Class<?> type = MismatchedGetterKeyRow.class;
        try {
            for (final String registered : List.of("userId", "userID", "user_id")) {
                for (final boolean direct : List.of(true, false)) {
                    if (direct) {
                        seedKey(type, registered);
                    } else {
                        CassandraExecutorBase.registerKeys(type, List.of(registered));
                    }
                    final var positional = CassandraExecutorBase.idsToCondition(type, "x");
                    for (final String supplied : List.of("userId", "userID", "user_id")) {
                        assertEquals(positional, CassandraExecutorBase.idsToCondition(type, Map.of(supplied, "x")));
                    }
                }
            }

            CassandraExecutorBase.entityKeyNamesMap.put(type, Tuple.of(ImmutableList.of("userId", "label"), ImmutableSet.of("userId", "label")));
            assertEquals(CassandraExecutorBase.idsToCondition(type, "x", "y"),
                    CassandraExecutorBase.idsToCondition(type, Map.of("label", "y", "user_id", "x")));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.idsToCondition(type, Map.of("userID", "x", "user_id", "y")));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.idsToCondition(type, Map.of("other", "x", "label", "y")));

            CassandraExecutorBase.entityKeyNamesMap.put(type, Tuple.of(ImmutableList.of("userId", "userID"), ImmutableSet.of("userId", "userID")));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.idsToCondition(type, Map.of("userId", "x", "userID", "y")));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(type);
        }
    }

    // ---- Batch guards, row containers, UDT fields, mapping & dataset helpers ----

    @Test
    public void checkBatchRowsNamesArgumentForNullElementAndEmptyCollection() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutorBase.checkBatchRows(Arrays.asList(new TestEntity(), null), "entities"));
        assertTrue(e.getMessage().contains("entities"), e.getMessage());

        final IllegalArgumentException empty = assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.checkBatchRows(Set.of(), "propsList"));
        assertTrue(empty.getMessage().contains("propsList"), empty.getMessage());

        CassandraExecutorBase.checkBatchRows(List.of(new TestEntity()), "entities");
    }

    @Test
    public void exactUdtFieldsPreservesEmptyAndTwoEntryImmutableMapsWithoutCopying() {
        final Map<String, Object> empty = Map.of();
        final Map<String, Object> two = Map.of("a", 1, "b", 2);
        assertSame(empty, CassandraExecutorBase.exactUdtFields(empty));
        assertSame(two, CassandraExecutorBase.exactUdtFields(two));
    }

    @Test
    public void nullColumnIntoNullRejectingRowCollectionNamesColumn() {
        assertAll(() -> assertRejectsNull(ArrayBlockingQueue.class, ArrayBlockingQueue.class), () -> assertRejectsNull(ArrayDeque.class, ArrayDeque.class),
                () -> assertRejectsNull(ConcurrentLinkedQueue.class, ConcurrentLinkedQueue.class), () -> assertRejectsNull(TreeSet.class, TreeSet.class),
                () -> assertRejectsNull(PriorityQueue.class, PriorityQueue.class), () -> assertRejectsNull(BlockingQueue.class, LinkedBlockingQueue.class),
                () -> assertKeepsNull(ArrayList.class, ArrayList.class), () -> assertKeepsNull(LinkedList.class, LinkedList.class),
                () -> assertKeepsNull(Queue.class, LinkedList.class), () -> assertKeepsNull(Deque.class, LinkedList.class),
                () -> assertEquals(3, ((ArrayBlockingQueue<?>) CassandraExecutorBase.newRowCollection(ArrayBlockingQueue.class, 3)).remainingCapacity()),
                () -> assertEquals(1, ((ArrayBlockingQueue<?>) CassandraExecutorBase.newRowCollection(ArrayBlockingQueue.class, 0)).remainingCapacity()),
                () -> {
                    final Collection<Object> sorted = CassandraExecutorBase.newRowCollection(TreeSet.class, 2);
                    CassandraExecutorBase.addRowValue(sorted, "Field", "a", "x");
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                            () -> CassandraExecutorBase.addRowValue(sorted, "Field", "b", 5));
                    assertEquals("Field (b, 5) is not accepted by the row collection java.util.TreeSet", e.getMessage());
                    assertInstanceOf(ClassCastException.class, e.getCause());
                });
    }

    @Test
    public void everyNullRejectingRowContainerNamesColumn() {
        assertAll(() -> assertMapRejectsNull(new ConcurrentSkipListMap<>()), () -> assertMapRejectsNull(new ConcurrentHashMap<>()),
                () -> assertMapRejectsNull(new Hashtable<>()), () -> assertMapKeepsNull(new TreeMap<>()), () -> assertMapKeepsNull(new HashMap<>()),
                () -> assertMapKeepsNull(new LinkedHashMap<>()), () -> assertRejectsNull(ConcurrentSkipListSet.class, ConcurrentSkipListSet.class), () -> {
                    final Collection<Object> sorted = CassandraExecutorBase.newRowCollection(ConcurrentSkipListSet.class, 2);
                    CassandraExecutorBase.addRowValue(sorted, "Column", "a", "x");
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                            () -> CassandraExecutorBase.addRowValue(sorted, "Column", "b", 5));
                    assertEquals("Column (b, 5) is not accepted by the row collection java.util.concurrent.ConcurrentSkipListSet", e.getMessage());
                    assertInstanceOf(ClassCastException.class, e.getCause());
                });
    }

    @Test
    public void addRowValueRethrowsNullPointerExceptionOfNullCollection() {
        final NullPointerException e = assertThrows(NullPointerException.class, () -> CassandraExecutorBase.addRowValue(null, "Column", "a", "x"));

        assertAll(() -> assertTrue(String.valueOf(e.getMessage()).contains("add("), String.valueOf(e.getMessage())),
                () -> assertFalse(String.valueOf(e.getMessage()).contains("getClass"), String.valueOf(e.getMessage())), () -> assertNull(e.getCause()));
    }

    @Test
    public void addRowValueAndPutRowValueDoNotInvokeThrowingToString() {
        final Object hostile = new Object() {
            @Override
            public String toString() {
                throw new IllegalStateException("toString exploded");
            }
        };

        final Collection<Object> sorted = new TreeSet<>();
        sorted.add("first");
        final IllegalArgumentException collEx = assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutorBase.addRowValue(sorted, "Column", "bad", hostile));
        assertTrue(collEx.getMessage().contains(hostile.getClass().getTypeName()), collEx.getMessage());
        assertInstanceOf(ClassCastException.class, collEx.getCause());

        final Map<String, Object> rejectMap = new HashMap<>() {
            private static final long serialVersionUID = 1L;

            @Override
            public Object put(final String key, final Object value) {
                throw new ClassCastException("rejected");
            }
        };
        final IllegalArgumentException mapEx = assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutorBase.putRowValue(rejectMap, "Column", "bad", hostile));
        assertTrue(mapEx.getMessage().contains(hostile.getClass().getTypeName()), mapEx.getMessage());
        assertInstanceOf(ClassCastException.class, mapEx.getCause());
    }

    @Test
    public void checkRowMapNamesFastPathAcceptsUniqueAndDuplicateNamesInStandardMaps() {
        final Map<String, Object> map = new HashMap<>();
        map.put("a", 1);
        final List<String> dupCols = List.of("a", "a");
        CassandraExecutorBase.checkRowMapNames(map, dupCols.size(), dupCols::get);

        final Map<String, Object> missingKey = new LinkedHashMap<>();
        missingKey.put("a", 1);
        final List<String> distinctCols = List.of("a", "b");
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.checkRowMapNames(missingKey, distinctCols.size(), distinctCols::get));
    }

    @Test
    public void dottedPathHelperEdgeCasesMatchPathSetter() {
        final BeanInfo pointInfo = ParserUtil.getBeanInfo(PointOwner.class);
        final BeanInfo bookInfo = ParserUtil.getBeanInfo(AddressBookOwner.class);
        final AddressBookOwner bookOwner = new AddressBookOwner();
        final BeanInfo homeInfo = ParserUtil.getBeanInfo(HomeOwner.class);
        final HomeOwner homeOwner = new HomeOwner();
        final Address home = new Address();
        homeOwner.setHome(home);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(new PointOwner(), pointInfo.getPropInfoChain("point.x"), 1, null)),
                () -> assertThrows(IllegalArgumentException.class, () -> pointInfo.setPropValue(new PointOwner(), "point.x", 1, true)),
                () -> assertTrue(DottedPaths.set(bookOwner, bookInfo.getPropInfoChain("addresses.city"), "Paris", null)),
                () -> assertEquals("Paris", bookOwner.getAddresses().getFirst().getCity()),
                () -> assertTrue(DottedPaths.set(homeOwner, homeInfo.getPropInfoChain("home.city"), "Paris", null)),
                () -> assertSame(home, homeOwner.getHome()), () -> assertEquals("Paris", home.getCity()),
                () -> assertEquals(List.of(), ParserUtil.getBeanInfo(GetterOnlyAddressOwner.class).getPropInfoChain("address.city")));
    }

    @Test
    public void unavailableReadOnlyIntermediateSkipsConversionForBothMappingPaths() {
        final CassandraExecutorBase.PropertyReader<String> reader = (property, value, index) -> {
            if (index != 0) {
                throw new AssertionError("Attempted to decode a value that cannot be assigned");
            }

            return value;
        };

        final List<String> columns = List.of("name", "parent.name");
        final Projection single = CassandraExecutorBase.readEntity("one", Projection.class, 2, columns::get, reader);
        final Projection mapped = CassandraExecutorBase.entityMapper(Projection.class, 2, columns::get, reader).apply("two");
        assertEquals("one", single.getName());
        assertEquals("two", mapped.getName());
    }

    @Test
    public void datasetColumnTypesAppliesBoundedPropertyTypes() {
        final Class<?>[] classes = new Class<?>[1];
        final Type<?>[] types = CassandraExecutorBase.datasetColumnTypes(BoundedGenericRow.class, List.of("scores"), classes);
        assertEquals(List.class, classes[0]);
        assertEquals(1, types[0].parameterTypes().size());
        assertEquals(Long.class, types[0].parameterTypes().get(0).javaType());
    }

    @Test
    public void defaultUpdatePropNamesOfRejectsMapEntityWhoseKeyIsNotPropertyName() {
        final IntegerKeyedMapEntity entity = new IntegerKeyedMapEntity();
        entity.put(7, "x");

        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutorBase.defaultUpdatePropNamesOf(entity, NamingPolicy.SNAKE_CASE));

        assertEquals(
                "Map entity keys must be property names, but found: 7 in Map entity of class: " + ClassUtil.getCanonicalClassName(IntegerKeyedMapEntity.class),
                exception.getMessage());
    }

    @Test
    @SuppressWarnings({ "deprecation", "rawtypes" })
    public void helperEdgeCasesCoverValueClassNameUdtBindingMapsScalarKeysAndInsertEmpty() throws Exception {
        // valueClassName: private java.* List/Set/Map/Collection/non-collection and private non-java class
        assertAll(() -> assertEquals("List", CassandraExecutorBase.valueClassName(Collections.singletonList(1))),
                () -> assertEquals("Set", CassandraExecutorBase.valueClassName(Collections.singleton(1))),
                () -> assertEquals("Map", CassandraExecutorBase.valueClassName(Collections.singletonMap("a", 1))),
                () -> assertEquals("Collection", CassandraExecutorBase.valueClassName(Collections.unmodifiableCollection(new ArrayList<>(List.of(1))))),
                () -> assertFalse(CassandraExecutorBase.valueClassName(Collections.emptyIterator()).isEmpty()),
                () -> assertEquals("PackagePrivateBean", CassandraExecutorBase.valueClassName(new PackagePrivateBean())));

        // udtBeanBinding: same userType with different parameterized BeanInfo + cleared WeakReference (null userType)
        final Object sharedUserType = new Object();
        final java.lang.reflect.Type stringBox = GenericBoxHolder.class.getDeclaredField("stringBox").getGenericType();
        final java.lang.reflect.Type intBox = GenericBoxHolder.class.getDeclaredField("intBox").getGenericType();
        final var b1 = CassandraExecutorBase.udtBeanBinding(stringBox, sharedUserType, u -> List.of("value"));
        final var b2 = CassandraExecutorBase.udtBeanBinding(intBox, sharedUserType, u -> List.of("value"));
        assertNotSame(b1, b2);
        // Seed a WeakReference(null) entry and trigger cache update with another userType to prune it
        CassandraExecutorBase.udtBeanBinding(GenericBox.class, null, u -> List.of("value"));
        assertNotNull(CassandraExecutorBase.udtBeanBinding(GenericBox.class, new Object(), u -> List.of("value")));

        // exactUdtFields: all 6 fast-path maps + non-fast-path TreeMap & Collections.singletonMap
        final Map<String, Object> hm = new HashMap<>();
        final Map<String, Object> lhm = new LinkedHashMap<>();
        final Map<String, Object> chm = new ConcurrentHashMap<>();
        final Map<String, Object> map1 = Map.of("a", 1);
        final Map<String, Object> mapN = Map.of("a", 1, "b", 2);
        final Map<String, Object> em = Map.of();
        final Map<String, Object> sm = Collections.singletonMap("a", 1);
        final TreeMap<String, Object> tm = new TreeMap<>();
        tm.put("a", 1);
        assertAll(() -> assertSame(hm, CassandraExecutorBase.exactUdtFields(hm)), () -> assertSame(lhm, CassandraExecutorBase.exactUdtFields(lhm)),
                () -> assertSame(chm, CassandraExecutorBase.exactUdtFields(chm)), () -> assertSame(map1, CassandraExecutorBase.exactUdtFields(map1)),
                () -> assertSame(mapN, CassandraExecutorBase.exactUdtFields(mapN)), () -> assertSame(em, CassandraExecutorBase.exactUdtFields(em)),
                () -> assertEquals(Map.of("a", 1), CassandraExecutorBase.exactUdtFields(sm)),
                () -> assertEquals(Map.of("a", 1), CassandraExecutorBase.exactUdtFields(tm)));

        // datasetColumnTypes: GenericArrayType and TypeVariable properties
        final Class<?>[] genericClasses = new Class<?>[2];
        final Type<?>[] genericTypes = CassandraExecutorBase.datasetColumnTypes(StringArrayGenericRow.class, List.of("item", "items"), genericClasses);
        assertEquals(String.class, genericClasses[0]);
        assertEquals(String[].class, genericClasses[1]);
        assertNotNull(genericTypes[0]);

        // canonicalKeyPropNames & keyIndex: unknown registered key + multiple aliases resolving to same property
        try {
            CassandraExecutorBase.entityKeyNamesMap.put(MismatchedGetterKeyRow.class,
                    Tuple.of(ImmutableList.of("userId", "user_id", "unknown"), ImmutableSet.of("userId", "user_id", "unknown")));
            final List<String> canonical = CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterKeyRow.class);
            assertTrue(canonical.contains("userID"));
            assertEquals(1, canonical.stream().filter("userID"::equals).count());

            // keyIndex with unknown registered key before real key
            CassandraExecutorBase.entityKeyNamesMap.put(MismatchedGetterKeyRow.class,
                    Tuple.of(ImmutableList.of("unknown", "userID"), ImmutableSet.of("unknown", "userID")));
            assertNotNull(CassandraExecutorBase.idsToCondition(MismatchedGetterKeyRow.class, Map.of("unknown", "u", "userId", "k")));

            // isScalarKey(null): single unregistered key name not in BeanInfo
            CassandraExecutorBase.entityKeyNamesMap.put(MismatchedGetterKeyRow.class, Tuple.of(ImmutableList.of("unknown"), ImmutableSet.of("unknown")));
            assertNotNull(CassandraExecutorBase.idsToCondition(MismatchedGetterKeyRow.class, Map.of("unknown", "v")));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(MismatchedGetterKeyRow.class);
        }

        // isScalarKey branches: primitive, primitive wrapper, enum, UUID, ByteBuffer, Date, raw Optional
        for (final String field : List.of("primInt", "boxedInt", "kind", "uuid", "buf", "legacyDate", "rawOptional", "abacusCount", "jdkCount")) {
            try {
                seedKey(ExtraScalarKeys.class, field);
                assertNotNull(CassandraExecutorBase.idsToCondition(ExtraScalarKeys.class, Map.of(field, "val")), field);
            } finally {
                CassandraExecutorBase.entityKeyNamesMap.remove(ExtraScalarKeys.class);
            }
        }

        // entityMapper & readEntity: leading-dot and unknown column names
        final CassandraExecutorBase.PropertyReader<String> reader = (prop, row, i) -> "v";
        final List<String> weirdCols = Arrays.asList(".leading", "unknown", "name");
        assertEquals("v", CassandraExecutorBase.entityMapper(Projection.class, weirdCols.size(), weirdCols::get, reader).apply("r").getName());
        assertEquals("v", CassandraExecutorBase.readEntity("r", Projection.class, weirdCols.size(), weirdCols::get, reader).getName());

        // checkRowMapNames: ConcurrentHashMap fast path + TreeMap slow path
        final Map<String, Object> concurrentRow = new ConcurrentHashMap<>();
        concurrentRow.put("a", 1);
        CassandraExecutorBase.checkRowMapNames(concurrentRow, 1, i -> "a");
        final Map<String, Object> treeRow = new TreeMap<>();
        treeRow.put("a", 1);
        CassandraExecutorBase.checkRowMapNames(treeRow, 1, i -> "a");

        // defaultUpdatePropNamesOf: Map entity entry matching key alias via BeanInfo (L2396-2397)
        final AliasedColumnKeyMapEntity mapEntity = new AliasedColumnKeyMapEntity();
        mapEntity.put("userId", "k1");
        mapEntity.put("USERID", "k2");
        mapEntity.put("label", "L1");
        mapEntity.put("unknownExtra", "X");
        final Collection<String> updateCols = CassandraExecutorBase.defaultUpdatePropNamesOf(mapEntity, NamingPolicy.SNAKE_CASE);
        assertEquals(List.of("label", "unknownExtra"), new ArrayList<>(updateCols));

        // prepareInsert(entity) with zero insertable values catches IllegalStateException -> IllegalArgumentException (L5042-5045)
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareInsert(new AllNullInsertEntity()));

        // removeKeyPropValue when registered key is not a bean property (L5357)
        try {
            CassandraExecutorBase.entityKeyNamesMap.put(MismatchedGetterKeyRow.class,
                    Tuple.of(ImmutableList.of("missing_key"), ImmutableSet.of("missing_key")));
            final Map<String, Object> row = new LinkedHashMap<>();
            row.put("label", "L");
            assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdateForTest(MismatchedGetterKeyRow.class, row));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(MismatchedGetterKeyRow.class);
        }
    }

    // ---- idsToCondition & entityToCondition ----

    @Test
    @SuppressWarnings("deprecation")
    public void nullClassOrEntityArgumentsThrowIllegalArgumentException() {
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.registerKeys(null, Arrays.asList("id")));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.getKeyNames(null));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.getKeyNameSet(null));
        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedIdsToCondition(null, 1L));
        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedEntityToCondition(null));

        assertThrows(IllegalArgumentException.class, () -> executor.get((Class<Object>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> executor.get((Class<Object>) null, (Collection<String>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> executor.gett((Class<Object>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> executor.gett((Class<Object>) null, (Collection<String>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> executor.delete((Class<?>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> executor.delete((Class<?>) null, (Collection<String>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> executor.exists((Class<?>) null, 1L));
        assertThrows(IllegalArgumentException.class, () -> executor.exists((Class<?>) null, Filters.eq("id", 1L)));
        assertThrows(IllegalArgumentException.class, () -> executor.execute((SP) null));
    }

    @Test
    public void idsToConditionSingleAndCompositeKeys() {
        final Condition single = TestCassandraExecutor.exposedIdsToCondition(TestEntity.class, 1L);
        assertNotNull(single);
        assertTrue(single.toString().contains("id"));

        final Condition composite = TestCassandraExecutor.exposedIdsToCondition(CompositeKeyEntity.class, "u1", "s1");
        assertNotNull(composite);
        assertTrue(composite.toString().toLowerCase(Locale.ROOT).contains("and"));
    }

    @Test
    public void idsToConditionValidationErrors() {
        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedIdsToCondition(TestEntity.class));
        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedIdsToCondition(TestEntity.class, 1L, 2L));
        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedIdsToCondition(CompositeKeyEntity.class, "onlyOne"));

        final IllegalArgumentException nullComposite = assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedIdsToCondition(CompositeKeyEntity.class, "u1", null));
        assertTrue(nullComposite.getMessage().contains("sessionId"), nullComposite.getMessage());

        final IllegalArgumentException emptyComposite = assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedIdsToCondition(CompositeKeyEntity.class, "u1", ""));
        assertTrue(emptyComposite.getMessage().contains("sessionId"), emptyComposite.getMessage());

        final IllegalArgumentException keyless = assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedIdsToCondition(SliceNKeylessEntity.class, "x"));
        assertNoKeyNames(keyless);
        assertFalse(keyless.getMessage().contains("[id]"), keyless.getMessage());
    }

    @Test
    public void namedKeysBindScalarValuesInKeyOrder() {
        final UUID uuid = UUID.fromString("bb60613b-184c-4b04-a7be-0b5ae8529906");
        assertEquals(Filters.eq("id", uuid), CassandraExecutorBase.idsToCondition(Users.class, N.asMap("id", uuid)));
        assertEquals(Filters.eq("id", uuid), CassandraExecutorBase.idsToCondition(OptionalKey.class, Map.of("id", uuid)));
        assertEquals(Filters.eq("id", 1L), CassandraExecutorBase.idsToCondition(TestEntity.class, Map.of("id", 1L)));

        final Map<String, String> keys = new LinkedHashMap<>();
        keys.put("sessionId", "s1");
        keys.put("user_id", "u1");
        final Condition named = CassandraExecutorBase.idsToCondition(CompositeKeyEntity.class, keys);
        assertEquals(CassandraExecutorBase.idsToCondition(CompositeKeyEntity.class, "u1", "s1"), named);
        assertEquals(Map.of("sessionId", "s1", "user_id", "u1"), keys);
    }

    @Test
    @SuppressWarnings("deprecation")
    public void namedScalarKeysFollowDeclaredColumnAfterReregistration() {
        final Map<String, Object> values = Map.of("label", "key", "optionalLabel", "key", "counter", 7L, "jdkCount", 8L, "abacusCount", 9, "created", 10L,
                "instant", 11L, "delay", "PT1S", "payload", new byte[] { 1, 2 }, "address", "127.0.0.1");

        try {
            values.forEach((name, value) -> {
                CassandraExecutorBase.registerKeys(ScalarKeys.class, List.of(name));
                assertEquals(Filters.eq(name, value), CassandraExecutorBase.idsToCondition(ScalarKeys.class, Map.of(name, value)), name);
            });
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(ScalarKeys.class);
        }
    }

    @Test
    public void malformedNamedKeysAreRejectedBeforeDispatch() {
        final RecordingExecutor recording = new RecordingExecutor();
        final Map<String, Object> nullKey = new HashMap<>();
        nullKey.put("id", null);

        for (final Map<?, ?> keys : List.of(Map.of(), nullKey, Map.of("other", "x"), Map.of("id", ""), Map.of(1, "x"), Map.of("", 7),
                Map.of("id", 1, "other", 2), Map.of("id", Filters.QME), Map.of("id", Filters.eq("other", 2)))) {
            assertThrows(IllegalArgumentException.class, () -> recording.delete(TestEntity.class, keys));
        }

        final Map<String, String> duplicate = new IdentityHashMap<>();
        duplicate.put(new String("userId"), "u1");
        duplicate.put(new String("userId"), "u2");
        for (final Map<?, ?> keys : List.of(duplicate, Map.of("userId", "u1"), Map.of("userId", "u1", "user_id", "u2"), Map.of("userId", "u1", "sessionId", ""),
                Map.of("userId", "u1", "label", "value"))) {
            assertThrows(IllegalArgumentException.class, () -> recording.exists(CompositeKeyEntity.class, keys));
        }

        assertTrue(recording.recorded.isEmpty());
    }

    @Test
    public void mapCanBeKeyItselfEvenIfItContainsAnIdField() {
        final Map<String, String> fields = Map.of("id", "value");
        for (final Class<?> entity : List.of(MapKey.class, WrappedMapKey.class, UdtKey.class, ObjectKey.class)) {
            assertEquals(Filters.eq("id", fields), CassandraExecutorBase.idsToCondition(entity, fields), entity.getSimpleName());
        }

        final Condition composite = CassandraExecutorBase.idsToCondition(CompositeWithMap.class, fields, 42L);
        assertEquals(Filters.and(Filters.eq("id", fields), Filters.eq("sequence", 42L)), composite);
        assertEquals(composite, CassandraExecutorBase.idsToCondition(CompositeWithMap.class, Map.of("sequence", 42L, "id", fields)));
    }

    @Test
    public void namedKeysMatchPositionalConditionsInSyncAndAsyncOperations() throws Exception {
        assertNamedKeyMatchesPositionalKey(TestEntity.class, 7L);
    }

    @Test
    public void driver3DateKeysMatchPositionalConditionsInSyncAndAsyncOperations() throws Exception {
        final LocalDate date = LocalDate.fromYearMonthDay(2024, 2, 29);
        assertEquals(Filters.eq("id", date), CassandraExecutorBase.idsToCondition(Driver3DateKey.class, Map.of("id", date)));
        assertNamedKeyMatchesPositionalKey(Driver3DateKey.class, date);
    }

    @Test
    public void keyValidationRejectsConditionValuesAcrossAllEntryPoints() {
        final Condition cond = Filters.eq("x", 1);

        final Map<String, Object> mapWithConditionKey = new LinkedHashMap<>();
        mapWithConditionKey.put("id", cond);
        mapWithConditionKey.put("name", "Ada");

        assertAll(
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedIdsToCondition(TestEntity.class, cond)).getMessage()
                                .contains("Condition")),
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdate(TestEntity.class, mapWithConditionKey)).getMessage()
                                .contains("Condition")));
    }

    @Test
    public void entityToConditionSingleCompositeAndValidation() {
        final TestEntity single = new TestEntity();
        single.setId(99L);
        final Condition singleCond = TestCassandraExecutor.exposedEntityToCondition(single);
        assertNotNull(singleCond);
        assertTrue(singleCond.toString().contains("id"));

        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedEntityToCondition(new TestEntity()));

        final CompositeKeyEntity composite = new CompositeKeyEntity();
        composite.setUserId("u1");
        composite.setSessionId("s1");
        final Condition compositeCond = TestCassandraExecutor.exposedEntityToCondition(composite);
        assertNotNull(compositeCond);
        assertTrue(compositeCond.toString().toLowerCase(Locale.ROOT).contains("and"));

        final CompositeKeyEntity missingSession = new CompositeKeyEntity();
        missingSession.setUserId("u1");
        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedEntityToCondition(missingSession));

        final SliceNKeylessEntity keyless = new SliceNKeylessEntity();
        keyless.setName("ada");
        assertNoKeyNames(assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedEntityToCondition(keyless)));
    }

    @Test
    public void entityToConditionRejectsConditionValueInObjectKeyProperty() {
        final ObjectKeyEntity entity = new ObjectKeyEntity();
        entity.setId(Filters.eq("x", 1));
        entity.setName("Ada");

        assertAll(
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedEntityToCondition(entity)).getMessage()
                        .contains("Condition")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class,
                        () -> TestCassandraExecutor.exposedEntityToConditionCollection(ObjectKeyEntity.class, List.of(entity))).getMessage()
                                .contains("Condition")));
    }

    @Test
    public void entityToConditionCollectionSingleKeyAndValidation() {
        final TestEntity a = new TestEntity();
        a.setId(1L);
        final TestEntity b = new TestEntity();
        b.setId(2L);
        final Condition cond = TestCassandraExecutor.exposedEntityToConditionCollection(TestEntity.class, Arrays.asList(a, b));
        assertNotNull(cond);
        assertTrue(cond.toString().toLowerCase(Locale.ROOT).contains("in"));

        final CompositeKeyEntity c1 = new CompositeKeyEntity();
        c1.setUserId("u1");
        c1.setSessionId("s1");
        final CompositeKeyEntity c2 = new CompositeKeyEntity();
        c2.setUserId("u2");
        c2.setSessionId("s2");

        assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedEntityToConditionCollection(CompositeKeyEntity.class, Arrays.asList(c1, c2)));
        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedEntityToConditionCollection(TestEntity.class, new ArrayList<>()));
        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedEntityToConditionCollection(TestEntity.class, Arrays.asList(a, null)));
        assertThrows(IllegalArgumentException.class, () -> TestCassandraExecutor.exposedEntityToConditionCollection(TestEntity.class, Arrays.asList(a, c1)));

        final SliceNKeylessEntity keyless = new SliceNKeylessEntity();
        keyless.setName("ada");
        assertNoKeyNames(assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedEntityToConditionCollection(SliceNKeylessEntity.class, List.of(keyless))));

        final BlankCodeEntity blank = new BlankCodeEntity();
        blank.setCode("");
        final BlankCodeEntity missing = new BlankCodeEntity();
        final IllegalArgumentException blankKey = assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedEntityToConditionCollection(BlankCodeEntity.class, List.of(blank)));
        final IllegalArgumentException nullKey = assertThrows(IllegalArgumentException.class,
                () -> TestCassandraExecutor.exposedEntityToConditionCollection(BlankCodeEntity.class, List.of(missing)));
        assertEquals("No property value specified in entity for key name: code", blankKey.getMessage());
        assertEquals("No property value specified in entity for key name: code", nullKey.getMessage());
    }

    @Test
    public void entityToConditionCollectionReadsSubclassInstancesThroughTheirOwnBeanInfo() {
        final FieldKeyParent parent = new FieldKeyParent();
        parent.id = "p";
        final HidingKeyChild child = new HidingKeyChild();
        child.id = "c";
        ((FieldKeyParent) child).id = "hidden";

        final Condition childAlone = CassandraExecutorBase.entityToCondition(child);
        assertEquals(Filters.eq("id", "c"), childAlone);
        assertEquals(Filters.in("id", List.of("p", "c")), CassandraExecutorBase.entityToCondition(FieldKeyParent.class, List.of(parent, child)));
        assertEquals(Filters.in("id", List.of("p")), CassandraExecutorBase.entityToCondition(FieldKeyParent.class, List.of(parent)));
    }

    @Test
    public void entityToConditionCollectionReadsUnresolvedKeyNamePerEntity() {
        CassandraExecutorBase.entityKeyNamesMap.put(NestedKeyHolder.class, Tuple.of(ImmutableList.of("home.code"), ImmutableSet.of("home.code")));

        try {
            final NestedKeyHolder first = new NestedKeyHolder();
            first.setHome(new Home());
            first.getHome().setCode("h1");
            final NestedKeyHolder second = new NestedKeyHolder();
            second.setHome(new Home());
            second.getHome().setCode("h2");

            assertNull(ParserUtil.getBeanInfo(NestedKeyHolder.class).getPropInfo("home.code"));
            assertEquals(Filters.in("home.code", List.of("h1", "h2")), CassandraExecutorBase.entityToCondition(NestedKeyHolder.class, List.of(first, second)));

            final NestedKeyHolder noKey = new NestedKeyHolder();
            noKey.setHome(new Home());
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.entityToCondition(NestedKeyHolder.class, List.of(first, noKey)));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(NestedKeyHolder.class);
        }
    }

    // ---- Synchronous CRUD operations ----

    @Test
    public void getAndGettOverloads() throws DuplicateResultException {
        assertNotNull(executor.get(TestEntity.class, 1L));
        assertNotNull(executor.get(TestEntity.class, Arrays.asList("id", "name"), 1L));
        assertNotNull(executor.get(TestEntity.class, Filters.eq("id", 1L)));
        assertNotNull(executor.get(TestEntity.class, Arrays.asList("id", "name"), Filters.eq("id", 1L)));

        assertNotNull(executor.gett(TestEntity.class, 1L));
        assertNotNull(executor.gett(TestEntity.class, Arrays.asList("id", "name"), 1L));
        assertNotNull(executor.gett(TestEntity.class, Filters.eq("id", 1L)));
        assertNotNull(executor.gett(TestEntity.class, Arrays.asList("id", "name"), Filters.eq("id", 1L)));
    }

    @Test
    public void insertOverloadsAndNullEntityValidation() {
        final TestEntity entity = new TestEntity();
        entity.setId(1L);
        entity.setName("test");
        assertNotNull(executor.insert(entity));

        final Map<String, Object> props = new HashMap<>();
        props.put("id", 1L);
        props.put("name", "test");
        assertNotNull(executor.insert(TestEntity.class, props));

        assertThrows(IllegalArgumentException.class, () -> executor.insert((Object) null));
    }

    @Test
    public void batchInsertOverloads() {
        final List<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());
        assertNotNull(executor.batchInsert(entities, TestBatchType.LOGGED));

        final List<Map<String, Object>> propsList = new ArrayList<>();
        propsList.add(new HashMap<>());
        propsList.add(new HashMap<>());
        assertNotNull(executor.batchInsert(TestEntity.class, propsList, TestBatchType.LOGGED));
    }

    @Test
    public void updateOverloadsAndNullEntityValidation() {
        final TestEntity entity = new TestEntity();
        entity.setId(1L);
        entity.setName("test");

        assertNotNull(executor.update(entity));
        assertNotNull(executor.update(entity, Arrays.asList("name")));

        final Map<String, Object> props = new HashMap<>();
        props.put("name", "updated");
        assertNotNull(executor.update(TestEntity.class, props, Filters.eq("id", 1L)));
        assertNotNull(executor.update("UPDATE test SET name = ? WHERE id = ?", "updated", 1L));

        assertThrows(IllegalArgumentException.class, () -> executor.update((Object) null));
        assertThrows(IllegalArgumentException.class, () -> executor.update((Object) null, Arrays.asList("name")));
    }

    @Test
    public void updateWithoutUpdatablePropertyReportsEntityClass() {
        final KeyOnlyEntity entity = new KeyOnlyEntity();
        entity.setId(1L);

        final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> executor.update(entity));
        final IllegalArgumentException batch = assertThrows(IllegalArgumentException.class, () -> executor.batchUpdate(List.of(entity), TestBatchType.LOGGED));

        assertAll(() -> assertFalse(single.getMessage().contains("propNamesToUpdate"), single.getMessage()),
                () -> assertTrue(single.getMessage().contains("No updatable non-key property"), single.getMessage()),
                () -> assertTrue(single.getMessage().contains(KeyOnlyEntity.class.getSimpleName()), single.getMessage()),
                () -> assertFalse(batch.getMessage().contains("propNamesToUpdate"), batch.getMessage()),
                () -> assertTrue(batch.getMessage().contains("No updatable non-key property"), batch.getMessage()),
                () -> assertTrue(batch.getMessage().contains(KeyOnlyEntity.class.getSimpleName()), batch.getMessage()));
    }

    @Test
    public void updateWithEmptyExplicitPropNamesNamesArgument() {
        final TestEntity entity = new TestEntity();
        entity.setId(1L);

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> executor.update(entity, new ArrayList<>()));

        assertTrue(e.getMessage().contains("propNamesToUpdate"), e.getMessage());
    }

    @Test
    public void batchUpdateOverloadsAndOversizedLimitOrder() {
        final List<TestEntity> entities = Arrays.asList(new TestEntity(), new TestEntity());
        assertNotNull(executor.batchUpdate(entities, TestBatchType.LOGGED));
        assertNotNull(executor.batchUpdate(entities, Arrays.asList("name"), TestBatchType.LOGGED));

        final List<Map<String, Object>> propsList = new ArrayList<>();
        propsList.add(new HashMap<>());
        propsList.add(new HashMap<>());
        assertNotNull(executor.batchUpdate(TestEntity.class, propsList, TestBatchType.LOGGED));

        final List<Object[]> parametersList = Arrays.asList(new Object[] { "updated1", 1L }, new Object[] { "updated2", 2L });
        assertNotNull(executor.batchUpdate("UPDATE test SET name = ? WHERE id = ?", parametersList, TestBatchType.LOGGED));

        final List<Object> oversizedWithLeadingNull = Collections.nCopies(65_536, null);
        assertThrows(IllegalStateException.class, () -> executor.batchUpdate(oversizedWithLeadingNull, TestBatchType.UNLOGGED));
    }

    @Test
    public void deleteOverloadsAndNullEntityValidation() {
        final TestEntity entity = new TestEntity();
        entity.setId(1L);

        assertNotNull(executor.delete(entity));
        assertNotNull(executor.delete(entity, Arrays.asList("name")));
        assertNotNull(executor.delete(TestEntity.class, 1L));
        assertNotNull(executor.delete(TestEntity.class, Arrays.asList("name"), 1L));
        assertNotNull(executor.delete(TestEntity.class, Filters.eq("id", 1L)));
        assertNotNull(executor.delete(TestEntity.class, Arrays.asList("name"), Filters.eq("id", 1L)));

        assertThrows(IllegalArgumentException.class, () -> executor.delete((Object) null));
        assertThrows(IllegalArgumentException.class, () -> executor.delete((Object) null, Arrays.asList("name")));
    }

    @Test
    public void batchDeleteOverloads() {
        final TestEntity e1 = new TestEntity();
        e1.setId(1L);
        final TestEntity e2 = new TestEntity();
        e2.setId(2L);
        final List<TestEntity> entities = Arrays.asList(e1, e2);

        assertNotNull(executor.batchDelete(entities));
        assertNotNull(executor.batchDelete(entities, Arrays.asList("name")));
        assertNotNull(executor.batchDelete(List.of(e1)));
    }

    // ---- Synchronous query operations: exists, count, list, query, stream, findFirst, queryFor*, execute ----

    @Test
    public void existsOverloads() {
        assertTrue(executor.exists(TestEntity.class, 1L));
        assertTrue(executor.exists(TestEntity.class, Filters.eq("id", 1L)));
        assertTrue(executor.exists("SELECT * FROM test WHERE id = ? LIMIT 1", 1L));
    }

    @Test
    public void existsByConditionProjectsKeyColumnsOrEveryColumnWithoutKey() {
        final RecordingExecutor recording = new RecordingExecutor();

        recording.exists(CompositeKeyEntity.class, Filters.eq("value", "x"));
        recording.exists(SliceNKeylessEntity.class, Filters.eq("name", "x"));

        assertEquals(List.of("SELECT user_id AS \"userId\", session_id AS \"sessionId\" FROM composite_key_entity WHERE value = :value LIMIT 1 [x]",
                "SELECT name AS \"name\" FROM slice_n_keyless_entity WHERE name = :name LIMIT 1 [x]"), recording.recorded);
    }

    @Test
    public void countOverloads() {
        assertEquals(0L, executor.count(TestEntity.class, Filters.eq("status", "active")));
        assertEquals(0L, executor.count("SELECT COUNT(*) FROM test WHERE status = ?", "active"));
    }

    @Test
    public void listOverloadsAndNullTargetClassValidation() {
        assertNotNull(executor.list(TestEntity.class, Filters.eq("status", "active")));
        assertNotNull(executor.list(TestEntity.class, Arrays.asList("id", "name"), Filters.eq("status", "active")));
        assertNotNull(executor.list("SELECT * FROM test WHERE status = ?", "active"));
        assertNotNull(executor.list(TestEntity.class, "SELECT * FROM test WHERE status = ?", "active"));

        assertThrows(IllegalArgumentException.class, () -> executor.list((Class<Object>) null, "SELECT * FROM t"));
    }

    @Test
    public void listReturnsMutableEmptyListForBaseHook() {
        final List<Object> nonEmpty = new ArrayList<>(List.of("a"));
        final TestCassandraExecutor emptyRows = new TestCassandraExecutor() {
            @Override
            @SuppressWarnings("unchecked")
            protected <T> List<T> toList(final Class<T> targetClass, final TestResultSet resultSet) {
                return (List<T>) Collections.emptyList();
            }
        };
        final TestCassandraExecutor someRows = new TestCassandraExecutor() {
            @Override
            @SuppressWarnings("unchecked")
            protected <T> List<T> toList(final Class<T> targetClass, final TestResultSet resultSet) {
                return (List<T>) nonEmpty;
            }
        };

        final List<String> empty = emptyRows.list(String.class, "SELECT name FROM t");

        assertAll(() -> assertDoesNotThrow(() -> empty.add("x")), () -> assertEquals(List.of("x"), empty),
                () -> assertSame(nonEmpty, someRows.list(Object.class, "SELECT name FROM t")));
    }

    @Test
    public void emptyRawRowListIsMutableWithDriver4ResultSet() {
        final CqlSession session = mock(CqlSession.class);
        final DriverContext context = mock(DriverContext.class);
        when(session.getContext()).thenReturn(context);
        when(context.getCodecRegistry()).thenReturn(CodecRegistry.DEFAULT);
        final ColumnDefinitions noVariables = mock(ColumnDefinitions.class);
        when(noVariables.size()).thenReturn(0);
        final PreparedStatement prepared = mock(PreparedStatement.class);
        when(prepared.getVariableDefinitions()).thenReturn(noVariables);
        when(prepared.bind(any(Object[].class))).thenReturn(mock(BoundStatement.class));
        when(prepared.bind()).thenReturn(mock(BoundStatement.class));
        when(session.prepare(anyString())).thenReturn(prepared);
        final AsyncResultSet emptyPage = mock(AsyncResultSet.class);
        when(emptyPage.currentPage()).thenReturn(Collections.emptyList());
        when(emptyPage.hasMorePages()).thenReturn(false);
        when(session.execute(any(Statement.class))).thenAnswer(invocation -> new SinglePageResultSet(emptyPage));

        final CassandraExecutor v4Executor = new CassandraExecutor(session);
        final List<Row> rows = v4Executor.list(Row.class, "SELECT * FROM t");
        final List<Object> objects = v4Executor.list(Object.class, "SELECT * FROM t");

        assertAll(() -> assertTrue(rows.isEmpty()), () -> assertDoesNotThrow(() -> rows.add(mock(Row.class))), () -> assertTrue(objects.isEmpty()),
                () -> assertDoesNotThrow(() -> objects.add("x")));
    }

    @Test
    public void queryOverloads() {
        assertNotNull(executor.query(TestEntity.class, Filters.eq("status", "active")));
        assertNotNull(executor.query(TestEntity.class, Arrays.asList("id", "name"), Filters.eq("status", "active")));
        assertNotNull(executor.query("SELECT * FROM test WHERE status = ?", "active"));
        assertNotNull(executor.query(TestEntity.class, "SELECT * FROM test WHERE status = ?", "active"));
    }

    @Test
    public void streamOverloadsAndNullArgumentValidation() {
        final Stream<TestEntity> stream1 = executor.stream(TestEntity.class, Filters.eq("status", "active"));
        assertNotNull(stream1);
        final Stream<TestEntity> stream2 = executor.stream(TestEntity.class, Arrays.asList("id", "name"), Filters.eq("status", "active"));
        assertNotNull(stream2);
        final Stream<Object[]> stream3 = executor.stream("SELECT * FROM test WHERE status = ?", "active");
        assertNotNull(stream3);
        final Stream<TestEntity> stream4 = executor.stream(TestEntity.class, "SELECT * FROM test WHERE status = ?", "active");
        assertNotNull(stream4);
        final Stream<TestEntity> stream5 = executor.stream(TestEntity.class, new TestStatement());
        assertNotNull(stream5);

        assertThrows(IllegalArgumentException.class, () -> executor.stream((Class<Object>) null, "SELECT * FROM t"));
        assertThrows(IllegalArgumentException.class, () -> executor.stream((Class<Object>) null, new TestStatement()));
        assertThrows(IllegalArgumentException.class, () -> executor.stream(TestEntity.class, (TestStatement) null));
    }

    @Test
    public void findFirstOverloads() {
        assertTrue(executor.findFirst(TestEntity.class, Filters.eq("id", 1L)).isPresent());
        assertTrue(executor.findFirst(TestEntity.class, Arrays.asList("id", "name"), Filters.eq("id", 1L)).isPresent());
        assertTrue(executor.findFirst("SELECT * FROM test WHERE id = ?", 1L).isPresent());
        assertTrue(executor.findFirst(TestEntity.class, "SELECT * FROM test WHERE id = ?", 1L).isPresent());
    }

    @Test
    public void queryForPrimitiveAndDateOverloadsWithCondition() {
        final Condition condition = Filters.eq("id", 1L);

        assertNotNull(executor.queryForBoolean(TestEntity.class, "active", condition));
        assertNotNull(executor.queryForChar(TestEntity.class, "grade", condition));
        assertNotNull(executor.queryForByte(TestEntity.class, "level", condition));
        assertNotNull(executor.queryForShort(TestEntity.class, "count", condition));
        assertNotNull(executor.queryForInt(TestEntity.class, "age", condition));
        assertNotNull(executor.queryForLong(TestEntity.class, "id", condition));
        assertNotNull(executor.queryForFloat(TestEntity.class, "score", condition));
        assertNotNull(executor.queryForDouble(TestEntity.class, "price", condition));
        assertNotNull(executor.queryForString(TestEntity.class, "name", condition));
        assertNotNull(executor.queryForDate(TestEntity.class, "createdDate", condition));
        assertNotNull(executor.queryForDate(TestEntity.class, java.sql.Date.class, "createdDate", condition));
    }

    @Test
    public void queryForPrimitiveAndDateOverloadsWithQuery() {
        assertNotNull(executor.queryForBoolean("SELECT active FROM test WHERE id = ?", 1L));
        assertNotNull(executor.queryForChar("SELECT grade FROM test WHERE id = ?", 1L));
        assertNotNull(executor.queryForByte("SELECT level FROM test WHERE id = ?", 1L));
        assertNotNull(executor.queryForShort("SELECT count FROM test WHERE id = ?", 1L));
        assertNotNull(executor.queryForInt("SELECT age FROM test WHERE id = ?", 1L));
        assertNotNull(executor.queryForLong("SELECT id FROM test WHERE id = ?", 1L));
        assertNotNull(executor.queryForFloat("SELECT score FROM test WHERE id = ?", 1L));
        assertNotNull(executor.queryForDouble("SELECT price FROM test WHERE id = ?", 1L));
        assertNotNull(executor.queryForString("SELECT name FROM test WHERE id = ?", 1L));
        assertNotNull(executor.queryForDate("SELECT created_date FROM test WHERE id = ?", 1L));
        assertNotNull(executor.queryForDate(java.sql.Date.class, "SELECT created_date FROM test WHERE id = ?", 1L));
    }

    @Test
    public void queryForSingleValueAndNonNullOverloadsAndValidation() {
        assertNotNull(executor.queryForSingleValue(TestEntity.class, String.class, "name", Filters.eq("id", 1L)));
        assertNotNull(executor.queryForSingleNonNull(TestEntity.class, String.class, "name", Filters.eq("id", 1L)));

        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(TestEntity.class, String.class, null, Filters.eq("id", 1L)));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleValue(TestEntity.class, String.class, "", Filters.eq("id", 1L)));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull(TestEntity.class, String.class, null, Filters.eq("id", 1L)));
        assertThrows(IllegalArgumentException.class, () -> executor.queryForSingleNonNull(TestEntity.class, String.class, "", Filters.eq("id", 1L)));
    }

    @Test
    public void conditionWithLimitRejectedOnlyByMethodsThatAppendTheirOwn() {
        final Condition limited = Criteria.builder().where(Filters.eq("accountId", 7L)).limit(5).build();
        final RecordingExecutor recording = new RecordingExecutor();
        final Class<LimitAccount> cls = LimitAccount.class;

        final List<Executable> calls = Arrays.asList(() -> recording.exposedPrepareQuery(cls, null, limited, 2), () -> recording.findFirst(cls, limited),
                () -> recording.findFirst(cls, List.of("name"), limited), () -> recording.exists(cls, limited), () -> recording.exists(cls, Filters.limit(1)),
                () -> recording.queryForBoolean(cls, "name", limited), () -> recording.queryForChar(cls, "name", limited),
                () -> recording.queryForByte(cls, "name", limited), () -> recording.queryForShort(cls, "name", limited),
                () -> recording.queryForInt(cls, "name", limited), () -> recording.queryForLong(cls, "name", limited),
                () -> recording.queryForFloat(cls, "name", limited), () -> recording.queryForDouble(cls, "name", limited),
                () -> recording.queryForString(cls, "name", limited), () -> recording.queryForDate(cls, "name", limited),
                () -> recording.queryForDate(cls, Timestamp.class, "name", limited), () -> recording.queryForSingleValue(cls, String.class, "name", limited),
                () -> recording.queryForSingleNonNull(cls, String.class, "name", limited));

        assertAll(calls.stream().map(call -> (Executable) () -> assertThrows(IllegalStateException.class, call)));
        assertEquals(List.of(), recording.recorded);

        recording.list(cls, List.of("name"), limited);
        recording.count(cls, limited);

        assertEquals(List.of("SELECT name AS \"name\" FROM limit_accounts WHERE account_id = :accountId LIMIT 5 [7]",
                "SELECT count(*) FROM limit_accounts WHERE account_id = :accountId LIMIT 5 [7]"), recording.recorded);
    }

    @Test
    public void executeOverloads() {
        assertNotNull(executor.execute("SELECT * FROM test"));
        assertNotNull(executor.execute("SELECT * FROM test WHERE id = ?", 1L));

        final Map<String, Object> params = new HashMap<>();
        params.put("id", 1L);
        assertNotNull(executor.execute("SELECT * FROM test WHERE id = :id", params));
        assertNotNull(executor.execute(new TestStatement()));
    }

    // ---- Helpers & fixtures ----

    @SuppressWarnings("unchecked")
    private static ThreadLocal<Boolean> positionalSpThreadLocal() throws Exception {
        final Field field = CassandraExecutorBase.class.getDeclaredField("POSITIONAL_SP_PARAMETERS");
        field.setAccessible(true);
        return (ThreadLocal<Boolean>) field.get(null);
    }

    private static void seedKey(final Class<?> entityClass, final String keyName) {
        CassandraExecutorBase.entityKeyNamesMap.put(entityClass, Tuple.of(ImmutableList.of(keyName), ImmutableSet.of(keyName)));
    }

    private static void assertNoKeyNames(final IllegalArgumentException exception) {
        assertEquals("No key names defined for entity class: " + ClassUtil.getCanonicalClassName(SliceNKeylessEntity.class)
                + " (annotate the key properties with @Id or register them via registerKeys)", exception.getMessage());
    }

    private static void assertNamedKeyMatchesPositionalKey(final Class<?> entity, final Object id) throws Exception {
        final RecordingExecutor recording = new RecordingExecutor();
        final Map<String, Object> key = Map.of("id", id);

        recording.exists(entity, id);
        recording.exists(entity, key);
        recording.recordingAsync().exists(entity, key).get();

        recording.delete(entity, List.of("name"), id);
        recording.delete(entity, List.of("name"), key);
        recording.recordingAsync().delete(entity, List.of("name"), key).get();

        assertEquals(6, recording.recorded.size());
        assertEquals(recording.recorded.get(0), recording.recorded.get(1));
        assertEquals(recording.recorded.get(0), recording.recorded.get(2));
        assertEquals(recording.recorded.get(3), recording.recorded.get(4));
        assertEquals(recording.recorded.get(3), recording.recorded.get(5));
    }

    private static void assertRejectsNull(final Class<?> rowClass, final Class<?> createdClass) {
        final Collection<Object> row = CassandraExecutorBase.newRowCollection(rowClass, 2);
        assertEquals(createdClass, row.getClass());
        CassandraExecutorBase.addRowValue(row, "Column", "a", "x");

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.addRowValue(row, "Column", "b", null));

        assertEquals("Column (b, null) is not accepted by the row collection " + createdClass.getName(), e.getMessage());
        assertInstanceOf(NullPointerException.class, e.getCause());
        assertEquals(List.of("x"), new ArrayList<>(row));
    }

    private static void assertKeepsNull(final Class<?> rowClass, final Class<?> createdClass) {
        final Collection<Object> row = CassandraExecutorBase.newRowCollection(rowClass, 2);
        assertEquals(createdClass, row.getClass());
        CassandraExecutorBase.addRowValue(row, "Column", "a", "x");
        CassandraExecutorBase.addRowValue(row, "Column", "b", null);

        assertEquals(Arrays.asList("x", null), new ArrayList<>(row));
    }

    private static void assertMapRejectsNull(final Map<String, Object> map) {
        CassandraExecutorBase.putRowValue(map, "Column", "a", "x");

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.putRowValue(map, "Column", "b", null));

        assertEquals("Column (b, null) is not accepted by the row map " + map.getClass().getName(), e.getMessage());
        assertInstanceOf(NullPointerException.class, e.getCause());
        assertEquals(Map.of("a", "x"), map);
    }

    private static void assertMapKeepsNull(final Map<String, Object> map) {
        CassandraExecutorBase.putRowValue(map, "Column", "a", "x");
        CassandraExecutorBase.putRowValue(map, "Column", "b", null);

        assertAll(() -> assertEquals(2, map.size()), () -> assertTrue(map.containsKey("b")), () -> assertNull(map.get("b")));
    }

    private static List<String> loadKeyNamesConcurrently(final Class<?> entityClass) throws Exception {
        CassandraExecutorBase.entityKeyNamesMap.remove(entityClass);
        final int threads = 8;
        final CyclicBarrier start = new CyclicBarrier(threads);
        final ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            final List<Future<List<String>>> futures = new ArrayList<>(threads);

            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return CassandraExecutorBase.getKeyNames(entityClass);
                }));
            }

            final List<String> winner = futures.get(0).get(30, TimeUnit.SECONDS);

            for (final Future<List<String>> future : futures) {
                assertSame(winner, future.get(30, TimeUnit.SECONDS));
            }

            return winner;
        } finally {
            pool.shutdownNow();
            CassandraExecutorBase.entityKeyNamesMap.remove(entityClass);
        }
    }

    static final class ScopeProbeExecutor extends TestCassandraExecutor {
        final List<String> events = new ArrayList<>();
        Runnable duringMapping = null;
        RuntimeException mappingFailure = null;

        @Override
        public TestResultSet execute(final String query, final Object... parameters) {
            events.add("bind " + isPositionalSpParameters());
            return new TestResultSet();
        }

        private void mapping() {
            events.add("map " + isPositionalSpParameters());

            if (duringMapping != null) {
                final Runnable r = duringMapping;
                duringMapping = null;
                r.run();
                events.add("map-after-nested " + isPositionalSpParameters());
            }

            if (mappingFailure != null) {
                throw mappingFailure;
            }
        }

        @Override
        protected <T> List<T> toList(final Class<T> targetClass, final TestResultSet resultSet) {
            mapping();
            return new ArrayList<>();
        }

        @Override
        protected Dataset extractData(final Class<?> targetClass, final TestResultSet resultSet) {
            mapping();
            return Dataset.empty();
        }

        @Override
        protected <T> T fetchOnlyOne(final Class<T> targetClass, final TestResultSet resultSet) {
            mapping();
            return null;
        }

        <T> T gettLikeShippedExecutors(final Class<T> targetClass, final Condition whereClause) {
            final SP cp = prepareQuery(targetClass, null, whereClause, 2);
            return fetchOnlyOne(targetClass, execute(cp));
        }
    }

    private static final class ScopeProbeAsync extends AsyncCassandraExecutorBase<TestRow, TestResultSet, TestStatement, TestPreparedStatement, TestBatchType> {
        private final ScopeProbeExecutor probe;

        private ScopeProbeAsync(final ScopeProbeExecutor probe) {
            super(probe);
            this.probe = probe;
        }

        @Override
        public ContinuableFuture<TestResultSet> execute(final String query) {
            return ContinuableFuture.completed(new TestResultSet());
        }

        @Override
        public ContinuableFuture<TestResultSet> execute(final String query, final Object... parameters) {
            probe.events.add("bind " + CassandraExecutorBase.isPositionalSpParameters());
            return ContinuableFuture.completed(new TestResultSet());
        }

        @Override
        public ContinuableFuture<TestResultSet> execute(final String query, final Map<String, Object> parameters) {
            return ContinuableFuture.completed(new TestResultSet());
        }

        @Override
        public ContinuableFuture<TestResultSet> execute(final TestStatement statement) {
            return ContinuableFuture.completed(new TestResultSet());
        }
    }

    @Table("users")
    public static class KeyColumnBean {
        @Id
        @Column("user_id")
        private String userId;
        private String displayName;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getDisplayName() {
            return displayName;
        }

        public void setDisplayName(final String displayName) {
            this.displayName = displayName;
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class Projection {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Projection getParent() {
            return null;
        }
    }

    public static class BoundedGenericRow<T extends List<Long>> {
        private T scores;

        public T getScores() {
            return scores;
        }

        public void setScores(final T scores) {
            this.scores = scores;
        }
    }

    public static class UrlKeyRow {
        private String URL; //NOSONAR
        private String label;
        private String note;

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

        public String getNote() {
            return note;
        }

        public void setNote(final String note) {
            this.note = note;
        }
    }

    public static class IdRow {
        @Id
        private String id;
        private String label;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class MismatchedGetterKeyRow {
        private String userID; //NOSONAR
        private String label;

        public String getUserId() {
            return userID;
        }

        public void setUserId(final String userId) {
            userID = userId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class RaceKeyNamesEntity {
        @Id
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }

    public static class RaceKeyNameSetEntity {
        @Id
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }
    }

    public static class BlankCodeEntity {
        @Id
        private String code;

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    @Entity
    public static class IntegerKeyedMapEntity extends LinkedHashMap<Integer, Object> {
        private static final long serialVersionUID = 1L;

        public Long getId() {
            return (Long) get(0);
        }

        public void setId(final Long id) {
            put(0, id);
        }
    }

    public static class AcronymSiblingKeyEntity {
        public String url;
        private Integer URL; //NOSONAR

        public Integer getURL() {
            return URL;
        }

        public void setURL(final Integer url) {
            URL = url;
        }
    }

    public static class MismatchedSiblingKeyEntity {
        public String userId;
        private Integer userID; //NOSONAR

        public Integer getUserId() {
            return userID;
        }

        public void setUserId(final Integer userId) {
            userID = userId;
        }
    }

    public static class MismatchedGetterKeyEntity {
        @JsonXmlField(name = "theUser")
        private String userID; //NOSONAR

        public String getUserId() {
            return userID;
        }

        public void setUserId(final String userId) {
            userID = userId;
        }
    }

    public static class AcronymKeyEntity {
        @JsonXmlField(name = "theId")
        private String ID; //NOSONAR
        @JsonXmlField(aliases = "link")
        private String URL; //NOSONAR

        public String getID() {
            return ID;
        }

        public void setID(final String id) {
            ID = id;
        }

        public String getURL() {
            return URL;
        }

        public void setURL(final String url) {
            URL = url;
        }
    }

    public static class CaseSiblingKeyEntity {
        public String ID; //NOSONAR
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    public static class PrefixShadowKeyEntity {
        private String active;
        private Integer children;
        public String isActive;
        public String hasChildren;

        public String getActive() {
            return active;
        }

        public void setActive(final String active) {
            this.active = active;
        }

        public Integer getChildren() {
            return children;
        }

        public void setChildren(final Integer children) {
            this.children = children;
        }
    }

    public static class AliasKeyEntity {
        @JsonXmlField(aliases = "nm")
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Table("field_key_rows")
    public static class FieldKeyEntity {
        public String userId;
        public String tenantId;
        public String name;
    }

    public static class MixedKeyEntity {
        public String tenantId;
        private String userId;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }
    }

    public static class ColumnKeyEntity {
        @Column("acct")
        private Long accountId;

        public Long getAccountId() {
            return accountId;
        }

        public void setAccountId(final Long accountId) {
            this.accountId = accountId;
        }
    }

    public static class FieldKeyParent {
        public String id; //NOSONAR
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class HidingKeyChild extends FieldKeyParent {
        public String id; //NOSONAR hides FieldKeyParent.id
    }

    public static class Home {
        private String code;

        public String getCode() {
            return code;
        }

        public void setCode(final String code) {
            this.code = code;
        }
    }

    public static class NestedKeyHolder {
        private Home home;
        private String label;

        public Home getHome() {
            return home;
        }

        public void setHome(final Home home) {
            this.home = home;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class ObjectKeyEntity {
        @Id
        private Object id;
        private String name;

        public Object getId() {
            return id;
        }

        public void setId(final Object id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class KeyOnlyEntity {
        @Id
        private Long id;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getDisplayName() {
            return "entity-" + id;
        }
    }

    @Table("limit_accounts")
    public static class LimitAccount {
        @Id
        private Long accountId;
        private String name;

        public Long getAccountId() {
            return accountId;
        }

        public void setAccountId(final Long accountId) {
            this.accountId = accountId;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class Address {
        private String city;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    @AccessFieldByMethod
    public static class GetterOnlyAddressOwner {
        private Address address = new Address();
        private String name;

        public Address getAddress() {
            return address;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class HomeOwner {
        private Address home;

        public Address getHome() {
            return home;
        }

        public void setHome(final Address home) {
            this.home = home;
        }
    }

    public record Point(int x) {
    }

    public static class PointOwner {
        private Point point;

        public Point getPoint() {
            return point;
        }

        public void setPoint(final Point point) {
            this.point = point;
        }
    }

    public static class AddressBookOwner {
        private List<Address> addresses;

        public List<Address> getAddresses() {
            return addresses;
        }

        public void setAddresses(final List<Address> addresses) {
            this.addresses = addresses;
        }
    }

    public static class ScalarKeys {
        public CharSequence label;
        public java.util.Optional<CharSequence> optionalLabel;
        public AtomicLong counter;
        public java.util.OptionalLong jdkCount;
        public OptionalInt abacusCount;
        public Calendar created;
        public Instant instant;
        public Duration delay;
        public byte[] payload;
        public InetAddress address;
    }

    public static class OptionalKey {
        @Id
        public java.util.Optional<UUID> id;
    }

    public static class Driver3DateKey {
        @Id
        public LocalDate id;
        public String name;
    }

    public static class MapKey {
        @Id
        public Map<String, String> id;
    }

    public static class WrappedMapKey {
        @Id
        public Optional<Map<String, String>> id;
    }

    public static class UdtKey {
        @Id
        @Column
        public TestEntity id;
    }

    public static class ObjectKey {
        @Id
        public Object id;
    }

    public static class CompositeWithMap {
        @Id
        public Map<String, String> id;
        @Id
        public long sequence;
    }

    static class PackagePrivateBean {
    }

    public static class GenericBox<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    private record GenericBoxHolder(GenericBox<String> stringBox, GenericBox<Integer> intBox) {
    }

    public static class BaseGenericArrayRow<T> {
        private T item;
        private T[] items;

        public T getItem() {
            return item;
        }

        public void setItem(final T item) {
            this.item = item;
        }

        public T[] getItems() {
            return items;
        }

        public void setItems(final T[] items) {
            this.items = items;
        }
    }

    public static class StringArrayGenericRow extends BaseGenericArrayRow<String> {
    }

    public enum SampleKind {
        A, B
    }

    @SuppressWarnings("rawtypes")
    public static class ExtraScalarKeys {
        public int primInt;
        public Integer boxedInt;
        public SampleKind kind;
        public UUID uuid;
        public java.nio.ByteBuffer buf;
        public Date legacyDate;
        public java.util.Optional rawOptional;
        public OptionalInt abacusCount;
        public java.util.OptionalLong jdkCount;
    }

    @Entity
    @Table("aliased_map_entity")
    public static class AliasedColumnKeyMapEntity extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        @Id
        @Column("pk_col")
        private String userID;
        private String label;

        public String getUserId() {
            return userID;
        }

        public void setUserId(final String userID) {
            this.userID = userID;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    @Table("all_null_insert")
    public static class AllNullInsertEntity {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }
}
