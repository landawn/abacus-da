/*
 * Copyright (C) 2026 HaiYang Li
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.FileNotFoundException;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import javax.xml.parsers.DocumentBuilderFactory;

import org.junit.jupiter.api.Test;
import org.w3c.dom.Document;

import com.datastax.oss.driver.api.core.cql.AsyncResultSet;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.cassandra.CqlBuilder.Dsl;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Throwables;

/**
 * Unit tests verifying the 2026-12-20 deep-review fixes across Cassandra CQL support classes
 * ({@link CqlColumns}, {@link CqlBuilder}, {@link ParsedCql}, {@link CassandraValues},
 * {@link CassandraContainers}, {@link CqlMapper}, {@link ResultSets}, {@link CqlText}) and
 * base executors ({@link CassandraExecutorBase}, {@link AsyncCassandraExecutorBase}).
 */
class CassandraDeepReview20261220CqlAndBaseTest extends CassandraExecutorBaseTestSupport {

    // ---- A1: CqlColumns ----

    public record TwoUpperColumns(@Column("UPC") String a, @Column("Upc") String b) {
    }

    public record UpperAndFieldColumn(@Column("UPC") String label, String upc) {
    }

    public record QuotedDistinctColumn(@Column("\"UPC\"") String upper, String upc) {
    }

    public record CaseSensitivePair(@Column("UPC") Long code, @Column("upc") String label) {
    }

    @Test
    void cqlColumnsRejectsUnquotedCaseFoldedCollisionsAndPreservesQuotedDistinctNames() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> CqlColumns.of(TwoUpperColumns.class).resolver(1, i -> "upc", false).apply(0)),
                () -> assertThrows(IllegalArgumentException.class, () -> CqlColumns.of(UpperAndFieldColumn.class).resolver(1, i -> "upc", false).apply(0)),
                () -> assertThrows(IllegalArgumentException.class, () -> CqlColumns.of(CaseSensitivePair.class).resolver(1, i -> "upc", false).apply(0)),
                () -> {
                    final var both = CqlColumns.of(CaseSensitivePair.class).resolver(2, i -> i == 0 ? "UPC" : "upc", false);
                    assertEquals("code", both.apply(0));
                    assertEquals("label", both.apply(1));
                }, () -> {
                    final var quoted = CqlColumns.of(QuotedDistinctColumn.class).resolver(2, i -> i == 0 ? "UPC" : "upc", false);
                    assertEquals("upper", quoted.apply(0));
                    assertEquals("upc", quoted.apply(1));
                    assertEquals("upc", CqlColumns.of(QuotedDistinctColumn.class).resolver(1, i -> "upc", false).apply(0));
                });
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

    @Test
    void cqlColumnsTargetsKeyColumnMatchesPhysicalQuotedAndWhitespaceSpellings() {
        final Predicate<String> targetsKey = CqlColumns.targetsKeyColumn(KeyColumnBean.class, NamingPolicy.SNAKE_CASE, Set.of("userId"));
        assertAll(() -> assertTrue(targetsKey.test("userId")), () -> assertTrue(targetsKey.test("user_id")), () -> assertTrue(targetsKey.test("USER_ID")),
                () -> assertTrue(targetsKey.test("\"user_id\"")), () -> assertTrue(targetsKey.test("  user_id  ")),
                () -> assertFalse(targetsKey.test("\"USER_ID\"")), () -> assertFalse(targetsKey.test("displayName")),
                () -> assertFalse(targetsKey.test("display_name")), () -> assertFalse(targetsKey.test(null)));
    }

    // ---- A2: CqlBuilder ----

    @Test
    void cqlBuilderAppendRejectsUnclosedBlockCommentsAfterCqlLiteralsAndComments() {
        assertAll(
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> Dsl.PSC.select("a").from("t").append("WHERE a = 'C:\\' /* unclosed")).getMessage()
                                .contains("block comment")),
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> Dsl.PSC.select("a").from("t").append("WHERE a = $$'$$ /* unclosed")).getMessage()
                                .contains("block comment")),
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> Dsl.PSC.select("a").from("t").append("WHERE a = 1 // '\n /* unclosed")).getMessage()
                                .contains("block comment")),
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> Dsl.PSC.select("a").from("t").append("WHERE a = `x` /* unclosed")).getMessage()
                                .contains("block comment")),
                () -> assertEquals("SELECT a FROM t WHERE a = 'C:\\' /* ok */ LIMIT 1",
                        Dsl.PSC.select("a").from("t").append("WHERE a = 'C:\\' /* ok */").limit(1).build().query()));
    }

    @Test
    void cqlBuilderGroupByAllowsDescAscColumnNamesAndGuardsUnmatchedClosingParen() {
        assertAll(
                () -> assertEquals("SELECT * FROM t GROUP BY desc",
                        Dsl.PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("desc"))).build().query()),
                () -> assertEquals("SELECT * FROM t GROUP BY a, asc",
                        Dsl.PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("a, asc"))).build().query()),
                () -> assertEquals("SELECT * FROM t GROUP BY addr.desc",
                        Dsl.PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("addr.desc"))).build().query()),
                () -> assertEquals("SELECT * FROM t GROUP BY a), b",
                        Dsl.PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("a), b"))).build().query()),
                () -> assertThrows(IllegalArgumentException.class, () -> Dsl.PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("a DESC")))),
                () -> assertThrows(IllegalArgumentException.class, () -> Dsl.PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("a, b ASC")))),
                () -> assertThrows(IllegalArgumentException.class, () -> Dsl.PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("a) DESC")))));
    }

    @Test
    void cqlBuilderRejectsNestedWhereInsideBinaryOrInConditions() {
        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> Dsl.PSC.select("*").from("t").where(Filters.eq("a", Filters.where(Filters.eq("b", 1)))).build()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> Dsl.PSC.select("*").from("t").where(Filters.in("a", List.of(Filters.where(Filters.eq("b", 1))))).build()),
                () -> assertEquals("SELECT * FROM t WHERE a = ?", Dsl.PSC.select("*").from("t").append(Filters.where(Filters.eq("a", 1))).build().query()));
    }

    @Test
    void cqlBuilderSetStringChecksBuilderStateBeforeBlankExpression() {
        assertAll(() -> assertThrows(IllegalStateException.class, () -> Dsl.PSC.select("a").from("t").set("   ")),
                () -> assertThrows(IllegalArgumentException.class, () -> Dsl.PSC.update("t").set("   ")));
    }

    @Table("items")
    public static class ItemTableBean {
        @Id
        private String id;
        private String itemName;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getItemName() {
            return itemName;
        }

        public void setItemName(final String itemName) {
            this.itemName = itemName;
        }
    }

    public static class OtherKeyOnlyBean {
        @Id
        private String onlyId;

        public String getOnlyId() {
            return onlyId;
        }

        public void setOnlyId(final String onlyId) {
            this.onlyId = onlyId;
        }
    }

    @Test
    void cqlBuilderAppendSetRestoresTableEntityClassOnFailure() {
        final CqlBuilder builder = Dsl.PSC.update(ItemTableBean.class);
        assertThrows(IllegalArgumentException.class, () -> builder.set(new OtherKeyOnlyBean()));
        final SP sp = builder.set("itemName").where(Filters.eq("id", "k1")).build();
        assertEquals("UPDATE items SET item_name = ? WHERE id = ?", sp.query());
        assertEquals(List.of("k1"), sp.parameters());
    }

    // ---- A3: ParsedCql ----

    @Test
    void parsedCqlRejectsLeadingColonGluedDollarQuoteAndEmptyQuotedMarkers() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = ::")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = ::foo")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET m = {f:::} WHERE id = :id")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET m = {f::")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :x$$foo$$")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :$$foo$$")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :\"\"")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :''")), () -> {
                    final ParsedCql validMap = ParsedCql.parse("UPDATE t SET m = {'k':$$v$$, :k2:$$v2$$} WHERE id = :id");
                    assertEquals("UPDATE t SET m = {'k':$$v$$, ?:$$v2$$} WHERE id = ?", validMap.parameterizedCql());
                    assertEquals(Map.of(0, "k2", 1, "id"), validMap.namedParameters());
                }, () -> {
                    final ParsedCql singleQuoted = ParsedCql.parse("SELECT * FROM t WHERE a = :'k''ey'");
                    assertEquals("SELECT * FROM t WHERE a = ?", singleQuoted.parameterizedCql());
                    assertEquals(Map.of(0, "'k''ey'"), singleQuoted.namedParameters());
                });
    }

    // ---- A4: CassandraValues.convertBlob ----

    @Test
    void convertBlobSupportsRowContainerCollectionFactoryAndRawIterable() {
        final ByteBuffer blob = ByteBuffer.wrap(new byte[] { 1, 2, 3 });

        final SequencedSet<?> sequencedSet = CassandraValues.convertBlob(blob, SequencedSet.class);
        final SequencedCollection<?> sequencedCollection = CassandraValues.convertBlob(blob, SequencedCollection.class);
        final ImmutableList<?> immutableList = CassandraValues.convertBlob(blob, ImmutableList.class);
        final ArrayDeque<?> deque = CassandraValues.convertBlob(blob, ArrayDeque.class);
        final Iterable<?> iterable = CassandraValues.convertBlob(blob, Iterable.class);

        assertAll(() -> assertEquals(List.of(blob), new ArrayList<>(sequencedSet)), () -> assertEquals(List.of(blob), new ArrayList<>(sequencedCollection)),
                () -> assertEquals(List.of(blob), immutableList), () -> assertEquals(List.of(blob), new ArrayList<>(deque)),
                () -> assertEquals(List.of(blob), iterable), () -> assertEquals(3, blob.remaining()));
    }

    // ---- A5: CassandraContainers ----

    public static final class CaseInsensitiveForwardingMap<K, V> extends TreeMap<K, V> {
        private static final long serialVersionUID = 1L;

        @SuppressWarnings("unchecked")
        public CaseInsensitiveForwardingMap() {
            super((a, b) -> String.CASE_INSENSITIVE_ORDER.compare(String.valueOf(a), String.valueOf(b)));
        }
    }

    public static class ForwardingMapHolder {
        private CaseInsensitiveForwardingMap<String, Object> map;

        public CaseInsensitiveForwardingMap<String, Object> getMap() {
            return map;
        }

        public void setMap(final CaseInsensitiveForwardingMap<String, Object> map) {
            this.map = map;
        }
    }

    @Test
    void cassandraContainersShortCircuitsObjectObjectMapAndDetectsForwardingTreeMapCollisions() {
        final ParameterizedType objectMap = new ParameterizedType() {
            @Override
            public Type[] getActualTypeArguments() {
                return new Type[] { Object.class, Object.class };
            }

            @Override
            public Type getRawType() {
                return Map.class;
            }

            @Override
            public Type getOwnerType() {
                return null;
            }
        };
        assertTrue(CassandraContainers.membersMatch(objectMap, Map.of("k", 1, 2, "v")));

        final Map<String, Object> distinctCaseKeys = new LinkedHashMap<>();
        distinctCaseKeys.put("abc", 1);
        distinctCaseKeys.put("ABC", 2);
        final com.landawn.abacus.type.Type<?> targetType = ParserUtil.getBeanInfo(ForwardingMapHolder.class).getPropInfo("map").type;
        assertThrows(IllegalArgumentException.class, () -> CassandraContainers.asDeclaredContainer(targetType, distinctCaseKeys));
    }

    // ---- A6: CqlMapper ----

    @Test
    void cqlMapperThrowsTypedExceptionsForMissingFileAndInvalidRoot() throws Exception {
        final UncheckedIOException missing = assertThrows(UncheckedIOException.class, () -> CqlMapper.loadFrom("/no/such/cql-mapper-20261220.xml"));
        assertInstanceOf(FileNotFoundException.class, missing.getCause());

        final Document doc = DocumentBuilderFactory.newInstance()
                .newDocumentBuilder()
                .parse(new ByteArrayInputStream("<root/>".getBytes(StandardCharsets.UTF_8)));
        assertThrows(ParsingException.class, () -> CqlMapper.requireCqlMapperRoot(doc, "inline"));
    }

    // ---- A7: ResultSets ----

    @Test
    void resultSetsClampsNegativeRemainingAndRejectsNullNextPage() {
        final AsyncResultSet firstPage = mock(AsyncResultSet.class);
        when(firstPage.remaining()).thenReturn(-5);
        when(firstPage.currentPage()).thenReturn(List.of());
        when(firstPage.hasMorePages()).thenReturn(true);
        when(firstPage.fetchNextPage()).thenReturn(CompletableFuture.completedFuture(null));

        final ResultSet wrapped = ResultSets.wrap(firstPage);
        assertEquals(0, wrapped.getAvailableWithoutFetching());
        final IllegalStateException ex = assertThrows(IllegalStateException.class, () -> wrapped.iterator().hasNext());
        assertTrue(ex.getMessage().contains("null"));
    }

    // ---- A8: CqlText bounded skip ----

    @Test
    void cqlTextBoundedSkipRespectsToIndex() {
        final String quoted = "'abc'def";
        assertEquals(2, CqlText.skipQuoted(quoted, 0, 3, '\''));
        assertEquals(4, CqlText.skipQuoted(quoted, 0, 5, '\''));

        final String dollar = "$$abc$$def";
        assertEquals(4, CqlText.skipDollarQuoted(dollar, 0, 5));
        assertEquals(6, CqlText.skipDollarQuoted(dollar, 0, 7));
    }

    // ---- B1: datasetColumnTypes bounded generic property ----

    public static class BoundedGenericRow<T extends List<Long>> {
        private T scores;

        public T getScores() {
            return scores;
        }

        public void setScores(final T scores) {
            this.scores = scores;
        }
    }

    @Test
    void datasetColumnTypesAppliesBoundedPropertyTypes() {
        final Class<?>[] classes = new Class<?>[1];
        final com.landawn.abacus.type.Type<?>[] types = CassandraExecutorBase.datasetColumnTypes(BoundedGenericRow.class, List.of("scores"), classes);
        assertEquals(List.class, classes[0]);
        assertEquals(1, types[0].parameterTypes().size());
        assertEquals(Long.class, types[0].parameterTypes().get(0).javaType());
    }

    // ---- B2: consumePositionalSpParameters ----

    @Test
    void consumePositionalSpParametersReadsAndClearsAtomically() {
        assertFalse(CassandraExecutorBase.consumePositionalSpParameters());
        CassandraExecutorBase.withPositionalSpParameters(() -> {
            assertTrue(CassandraExecutorBase.consumePositionalSpParameters());
            assertFalse(CassandraExecutorBase.isPositionalSpParameters());
            assertFalse(CassandraExecutorBase.consumePositionalSpParameters());
            return null;
        });
        assertFalse(CassandraExecutorBase.isPositionalSpParameters());
    }

    // ---- B3: EntityMetadata.udts strong raw caching ----

    @Test
    void udtBeanBindingCachesRawClassStronglyAndReusesBinding() {
        final Object driverType = new Object();
        final var first = CassandraExecutorBase.udtBeanBinding(KeyColumnBean.class, driverType, dt -> List.of("user_id", "display_name"));
        final var second = CassandraExecutorBase.udtBeanBinding(KeyColumnBean.class, driverType, dt -> List.of("user_id", "display_name"));
        assertSame(first, second);
        assertEquals("userId", first.property(0).name);
        assertEquals("displayName", first.property(1).name);
    }

    // ---- B4 & B6: @Entity Map subclass null-hostile & key-column exclusion ----

    @Entity
    @Table("users")
    public static final class NullHostileUserMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        @Id
        @Column("user_id")
        private String userId;

        @Override
        public boolean containsKey(final Object key) {
            if (key == null) {
                throw new NullPointerException("null key");
            }
            return super.containsKey(key);
        }

        @Override
        public Object get(final Object key) {
            if (key == null) {
                throw new NullPointerException("null key");
            }
            return super.get(key);
        }

        @Override
        public Object put(final String key, final Object value) {
            if (key == null || value == null) {
                throw new NullPointerException("null key or value");
            }
            return super.put(key, value);
        }

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }
    }

    @Test
    void mapEntityUpdateHandlesNullHostileMapAndExcludesPrimaryKeyColumnSpellings() {
        final NullHostileUserMap entity = new NullHostileUserMap();
        entity.setUserId("u1");
        entity.put("user_id", "u1");
        entity.put("\"user_id\"", "u1");
        entity.put(" user_id ", "u1");
        entity.put("name", "Ada");

        final List<String> propsWithNull = new ArrayList<>();
        propsWithNull.add(null);
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(entity, propsWithNull));

        final Collection<String> defaultProps = CassandraExecutorBase.defaultUpdatePropNamesOf(entity, NamingPolicy.SNAKE_CASE);
        assertEquals(List.of("name"), new ArrayList<>(defaultProps));
        assertNotNull(executor.exposedPrepareUpdate(entity, defaultProps));
    }

    // ---- B5: Key Condition rejection ----

    @Test
    void keyValidationRejectsConditionValuesAcrossAllEntryPoints() {
        final var cond = Filters.eq("x", 1);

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

    @Test
    void entityToConditionRejectsConditionValueInObjectKeyProperty() {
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

    // ---- B7: addRowValue / putRowValue describeRejected ----

    @Test
    void addRowValueAndPutRowValueDoNotInvokeThrowingToString() {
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

    // ---- B10: exactUdtFields immutable maps ----

    @Test
    void exactUdtFieldsPreservesEmptyAndTwoEntryImmutableMapsWithoutCopying() {
        final Map<String, Object> empty = Map.of();
        final Map<String, Object> two = Map.of("a", 1, "b", 2);
        assertSame(empty, CassandraExecutorBase.exactUdtFields(empty));
        assertSame(two, CassandraExecutorBase.exactUdtFields(two));
    }

    // ---- B11: checkRowMapNames fast path ----

    @Test
    void checkRowMapNamesFastPathAcceptsUniqueAndDuplicateNamesInStandardMaps() {
        final Map<String, Object> map = new HashMap<>();
        map.put("a", 1);
        final List<String> dupCols = List.of("a", "a");
        CassandraExecutorBase.checkRowMapNames(map, dupCols.size(), dupCols::get);

        final Map<String, Object> missingKey = new LinkedHashMap<>();
        missingKey.put("a", 1);
        final List<String> distinctCols = List.of("a", "b");
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.checkRowMapNames(missingKey, distinctCols.size(), distinctCols::get));
    }

    // ---- B12: MemoizedFunction interruptible, findFirst via readRow, stream null stmt, batchUpdate 65535 order, batchDelete delegation ----

    @Test
    void memoizedFunctionWaitingThreadIsInterruptible() throws Exception {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final Throwables.Function<String, String, Exception> memoized = AsyncCassandraExecutorBase.memoize(input -> {
            entered.countDown();
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return input;
        });

        final Thread owner = new Thread(() -> {
            try {
                memoized.apply("x");
            } catch (final Exception ignored) {
                // ignored in test background owner
            }
        });
        owner.start();
        assertTrue(entered.await(5, TimeUnit.SECONDS));

        final AtomicReference<Throwable> waiterFailure = new AtomicReference<>();
        final Thread waiter = new Thread(() -> {
            try {
                memoized.apply("x");
            } catch (final Throwable t) {
                waiterFailure.set(t);
            }
        });
        waiter.start();
        // Give waiter a moment to block in waitFor.get(), then interrupt it.
        Thread.sleep(50);
        waiter.interrupt();
        waiter.join(5_000);
        release.countDown();
        owner.join(5_000);

        assertFalse(waiter.isAlive());
        assertInstanceOf(InterruptedException.class, waiterFailure.get());
    }

    @Test
    void asyncFindFirstUsesReadRowWithoutCallingCreateRowMapper() throws Exception {
        final CassandraExecutor sync = mock(CassandraExecutor.class);
        final com.datastax.oss.driver.api.core.CqlSession session = mock(com.datastax.oss.driver.api.core.CqlSession.class);
        final AsyncResultSet ars = mock(AsyncResultSet.class);
        final Row row = mock(Row.class);
        final com.datastax.oss.driver.api.core.cql.BoundStatement bound = mock(com.datastax.oss.driver.api.core.cql.BoundStatement.class);

        when(sync.session()).thenReturn(session);
        when(sync.prepareStatement("SELECT name FROM t WHERE id = ?", 1)).thenReturn(bound);
        when(session.executeAsync(bound)).thenReturn(CompletableFuture.completedFuture(ars));
        when(ars.currentPage()).thenReturn(List.of(row));
        when(ars.hasMorePages()).thenReturn(false);
        when(sync.readRow(String.class, row)).thenReturn("Ada");

        final AsyncCassandraExecutor async = new AsyncCassandraExecutor(sync);
        assertEquals("Ada", async.findFirst(String.class, "SELECT name FROM t WHERE id = ?", 1).get().orElseThrow());
        verify(sync).readRow(String.class, row);
        verify(sync, never()).createRowMapper(String.class);
    }

    @Test
    void baseStreamNullStatementBatchUpdateLimitOrderAndBatchDeleteDelegation() {
        assertThrows(IllegalArgumentException.class, () -> executor.stream(TestEntity.class, (TestStatement) null));

        final List<Object> oversizedWithLeadingNull = Collections.nCopies(65_536, null);
        assertThrows(IllegalStateException.class, () -> executor.batchUpdate(oversizedWithLeadingNull, TestBatchType.UNLOGGED));

        final TestEntity entity = new TestEntity();
        entity.setId(1L);
        final TestResultSet deleted = executor.batchDelete(List.of(entity));
        assertNotNull(deleted);
    }
}
