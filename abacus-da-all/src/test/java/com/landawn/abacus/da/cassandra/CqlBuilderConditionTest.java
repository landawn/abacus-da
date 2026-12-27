/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NAC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NLC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSB;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PAC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PLC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSB;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.SCCB;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.entity.Account;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SortDirection;
import com.landawn.abacus.query.SqlDialect;
import com.landawn.abacus.query.condition.AbstractCondition;
import com.landawn.abacus.query.condition.And;
import com.landawn.abacus.query.condition.Cell;
import com.landawn.abacus.query.condition.Clause;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.Criteria;
import com.landawn.abacus.query.condition.GroupBy;
import com.landawn.abacus.query.condition.Having;
import com.landawn.abacus.query.condition.In;
import com.landawn.abacus.query.condition.InSubQuery;
import com.landawn.abacus.query.condition.Limit;
import com.landawn.abacus.query.condition.On;
import com.landawn.abacus.query.condition.Operator;
import com.landawn.abacus.query.condition.SubQuery;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;

public class CqlBuilderConditionTest extends TestBase {

    private static final String SUB_SELECT = "SELECT id FROM u";

    // ---- Supported WHERE / IF relations, AND junctions & null handling ----

    @Test
    public void whereSupportsEveryCqlBinaryOperatorAndAndJunction() {
        assertAll(
                () -> assertEquals("SELECT value FROM items WHERE value >= ?", PSC.select("value").from("items").where(Filters.ge("value", 1)).build().query()),
                () -> assertEquals("SELECT value FROM items WHERE value <= ?", PSC.select("value").from("items").where(Filters.le("value", 1)).build().query()),
                () -> assertEquals("SELECT value FROM items WHERE value > ?", PSC.select("value").from("items").where(Filters.gt("value", 1)).build().query()),
                () -> assertEquals("SELECT value FROM items WHERE value < ?", PSC.select("value").from("items").where(Filters.lt("value", 1)).build().query()),
                () -> assertEquals("SELECT value FROM items WHERE value != ?", PSC.select("value").from("items").where(Filters.ne("value", 1)).build().query()),
                () -> assertEquals("SELECT value FROM items WHERE value LIKE ?",
                        PSC.select("value").from("items").where(Filters.like("value", "a%")).build().query()),
                () -> assertEquals("SELECT id FROM account WHERE a = ? AND b = ?",
                        PSC.select("id").from("account").where(Filters.and(Filters.eq("a", 1), Filters.eq("b", 2))).build().query()));

        final CqlBuilder singleConjunct = PSC.select("id").from("items");
        singleConjunct.appendCondition(Filters.where(new And(List.of(Filters.eq("price", 9)))));
        final SP statement = singleConjunct.build();
        assertEquals("SELECT id FROM items WHERE price = ?", statement.query());
        assertEquals(List.of(9), statement.parameters());
    }

    @Test
    public void nullComparisonsAreRejectedInWhereButAllowedForEqualityInIf() {
        assertThrows(IllegalArgumentException.class, () -> PSC.select("value").from("items").where(Filters.eq("value", null)).build());
        assertThrows(IllegalArgumentException.class, () -> SCCB.select("id").from("account").where(Filters.eq("firstName", null)).build());

        final SP onlyIfNullSp = PSC.update("account").set("firstName").where(Filters.eq("id", 1)).onlyIf(Filters.eq("deletedAt", null)).build();
        assertEquals("UPDATE account SET first_name = ? WHERE id = ? IF deleted_at = ?", onlyIfNullSp.query());
        assertNull(onlyIfNullSp.parameters().get(onlyIfNullSp.parameters().size() - 1));

        assertEquals("UPDATE account SET first_name = 'updated' WHERE id = 1 IF deleted_at = null",
                SCCB.update("account").set("first_name = 'updated'").where(Filters.eq("id", 1)).onlyIf(Filters.eq("deleted_at", null)).build().query());

        final CqlBuilder base = PSC.update("items").set("value").where(Filters.eq("key", 1));
        assertThrows(IllegalArgumentException.class, () -> base.onlyIf(Filters.gt("value", null)));
        assertThrows(IllegalArgumentException.class, () -> base.onlyIf(Filters.like("value", "a%")));
        assertThrows(IllegalArgumentException.class, () -> base.onlyIf(Filters.where(Filters.eq("value", 1))));
        assertThrows(IllegalArgumentException.class, () -> base.onlyIf(new Having(Filters.eq("value", 1))));
        assertEquals("Cassandra CQL does not support SQL clause condition: ON",
                assertThrows(IllegalArgumentException.class, () -> base.onlyIf(new On(Filters.eq("b", 2)))).getMessage());
        assertThrows(IllegalArgumentException.class, () -> base.onlyIf(new On("value", "key")));
        assertThrows(IllegalArgumentException.class, () -> base.onlyIf(Filters.or(Filters.eq("value", 1), Filters.eq("value", 2))));
        assertEquals("The junction condition(AND) doesn't include any element.",
                assertThrows(IllegalArgumentException.class, () -> base.onlyIf(new And())).getMessage());
        assertEquals("UPDATE items SET value = ? WHERE key = ? IF value > 1", base.onlyIf(Filters.expr("value > 1")).build().query());
    }

    @Test
    public void whereClauseAsIfConditionIsRejectedWhileAppendedWhereStillRenders() {
        assertAll(() -> {
            final CqlBuilder builder = PSC.update("t").set("a").where(Filters.eq("k", 1));
            assertThrows(IllegalArgumentException.class, () -> builder.onlyIf(Filters.where(Filters.eq("b", 2))));

            final SP sp = builder.onlyIf(Filters.eq("b", 2)).build();
            assertEquals("UPDATE t SET a = ? WHERE k = ? IF b = ?", sp.query());
            assertEquals(N.asList(1, 2), sp.parameters());
        }, () -> {
            final CqlBuilder builder = SCCB.deleteFrom("t").where(Filters.eq("k", 1));
            assertThrows(IllegalArgumentException.class, () -> builder.onlyIf(Filters.where("b = 1")));
            assertEquals("DELETE FROM t WHERE k = 1 IF EXISTS", builder.ifExists().build().query());
        }, () -> assertEquals("SELECT a FROM t WHERE c = ?", PSC.select("a").from("t").append(Filters.where(Filters.eq("c", 2))).build().query()));
    }

    @Test
    public void whereRejectsUnrecognizedAndClauseConditionsWithoutMutatingBuilder() {
        assertThrows(IllegalArgumentException.class, () -> PSC.select("value").from("items").where(Filters.groupBy("value")).build());

        final CqlBuilder select = PSC.select("id").from("t");
        final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> select.where(new TextCondition("odd-condition")));
        assertEquals("Unsupported condition: odd-condition", error.getMessage());
        assertEquals("SELECT id FROM t", select.build().query());
    }

    // ---- Single-column & multi-column IN relations ----

    @Test
    public void inRelationRendersPositionalNamedAndQmePlaceholdersWithoutCollisions() {
        assertEquals("SELECT id FROM account WHERE id IN (?, ?, ?)",
                PSC.select("id").from("account").where(Filters.in("id", N.asList(1, 2, 3))).build().query());
        assertEquals("SELECT id FROM account WHERE id IN (:id1, :id2, :id3)",
                NSC.select("id").from("account").where(Filters.in("id", N.asList(1, 2, 3))).build().query());

        final CqlBuilder.Dsl namedDsl = CqlBuilder.Dsl
                .forDialect(SqlDialect.builder().namingPolicy(NamingPolicy.SNAKE_CASE).sqlPolicy(SqlDialect.SqlPolicy.NAMED_SQL).build());
        assertTrue(
                namedDsl.select("value").from("items").where(Filters.in("value", Arrays.asList(1, 2))).build().query().contains("value IN (:value1, :value2)"));

        final SP qme = PSC.select("firstName").from("account").where(Filters.in("id", Arrays.asList(1, Filters.QME, 3))).build();
        assertTrue(qme.query().endsWith("WHERE id IN (?, ?, ?)"), qme.query());
        assertEquals(N.asList(1, 3), qme.parameters());

        final SP nonColliding = NSC.select("a").from("t").where(Filters.and(Filters.in("a", List.of(1, 2)), Filters.eq("a1", 3))).build();
        assertEquals("SELECT a FROM t WHERE a IN (:a1, :a2) AND a1 = :a1_2", nonColliding.query());
        assertEquals(List.of(1, 2, 3), nonColliding.parameters());

        assertEquals("UPDATE t SET b = :b WHERE id = :id IF b IN (:b1, :b2)",
                NSC.update("t").set("b").where(Filters.eq("id", 1)).onlyIf(Filters.in("b", List.of(1, 2))).build().query());
    }

    @Test
    public void inRelationRequiresNonEmptyNonNullValuesAndRollsBackOnError() {
        assertThrows(IllegalArgumentException.class, () -> PSC.select("value").from("items").where(Filters.in("value", Collections.emptyList())).build());
        assertThrows(IllegalArgumentException.class, () -> PSC.select("value").from("items").where(Filters.in("value", Arrays.asList(1, null))).build());

        final In in = mock(In.class);
        when(in.propName()).thenReturn("price");
        final CqlBuilder query = PSC.select("id").from("items");
        doReturn(ImmutableList.empty()).when(in).values();
        assertEquals("A Cassandra CQL IN relation requires at least one value",
                assertThrows(IllegalArgumentException.class, () -> query.appendCondition(in)).getMessage());
        doReturn(ImmutableList.of(1, null)).when(in).values();
        assertEquals("A Cassandra CQL IN relation cannot contain null values",
                assertThrows(IllegalArgumentException.class, () -> query.appendCondition(in)).getMessage());

        final SP statement = query.where(Filters.eq("id", 3)).build();
        assertEquals("SELECT id FROM items WHERE id = ?", statement.query());
        assertEquals(List.of(3), statement.parameters());
    }

    @Test
    public void multiColumnInRendersTuplesAndOneColumnRowsRenderPlainIn() {
        final Condition tupleIn = Filters.in(List.of("firstName", "order"), List.of(List.of("a", 1), List.of("b", 2)));

        final SP positional = PSC.select("id").from("t").where(Filters.and(Filters.eq("id", 9), tupleIn)).limit(3).build();
        assertEquals("SELECT id FROM t WHERE id = ? AND (first_name, \"order\") IN ((?, ?), (?, ?)) LIMIT 3", positional.query());
        assertEquals(List.of(9, "a", 1, "b", 2), positional.parameters());

        final SP named = NSC.select("id").from("t").where(tupleIn).build();
        assertEquals("SELECT id FROM t WHERE (first_name, \"order\") IN ((:firstName1, :order1), (:firstName2, :order2))", named.query());
        assertEquals(List.of("a", 1, "b", 2), named.parameters());
        assertEquals("SELECT id FROM t WHERE (first_name, \"order\") IN ((?, ?), (?, ?))", ParsedCql.parse(named.query()).parameterizedCql());

        assertEquals("SELECT id FROM t WHERE (first_name, \"order\") IN (('a', 1), ('b', 2))", SCCB.select("id").from("t").where(tupleIn).build().query());

        final Condition singleCol = Filters.in(List.of("ck"), List.of(List.of(1), new Object[] { List.of(2, 3) }));
        final SP singlePositional = PSC.select("id").from("t").where(singleCol).build();
        assertEquals("SELECT id FROM t WHERE ck IN (?, ?)", singlePositional.query());
        assertEquals(List.of(1, List.of(2, 3)), singlePositional.parameters());

        final SP singleNamed = NSC.deleteFrom("t").where("id = 1").onlyIf(Filters.in(List.of("ck"), List.of(List.of(1), List.of(2)))).build();
        assertEquals("DELETE FROM t WHERE id = 1 IF ck IN (:ck1, :ck2)", singleNamed.query());
        assertEquals(List.of(1, 2), singleNamed.parameters());

        // IBATIS_SQL policy for single-column IN and multi-column tuple IN (L4680, L4773)
        final CqlBuilder.Dsl ibatisDsl = CqlBuilder.Dsl
                .forDialect(SqlDialect.builder().namingPolicy(NamingPolicy.SNAKE_CASE).sqlPolicy(SqlDialect.SqlPolicy.IBATIS_SQL).build());
        assertEquals("SELECT id FROM t WHERE id IN (#{id1}, #{id2})", ibatisDsl.select("id").from("t").where(Filters.in("id", List.of(1, 2))).build().query());
        assertEquals("SELECT id FROM t WHERE (first_name, \"order\") IN ((#{firstName1}, #{order1}), (#{firstName2}, #{order2}))",
                ibatisDsl.select("id").from("t").where(tupleIn).build().query());
    }

    @Test
    public void multiColumnInNamedMarkersNamingPoliciesMutableValuesAndRejections() {
        final List<List<Integer>> rows = new ArrayList<>();
        for (int i = 0; i < 11; i++) {
            rows.add(List.of(i, i * 10));
        }
        final SP unique = NSC.select("id").from("t").where(Filters.in(List.of("c", "c1"), rows)).build();
        assertEquals(22, unique.parameters().size());
        assertEquals(22, Set.copyOf(ParsedCql.parse(unique.query()).namedParameters().values()).size(), unique.query());

        final Condition in = Filters.in(List.of("firstName", "\"Q\""), List.of(List.of("a", 1), new Object[] { "b", 2 }));
        final Condition one = Filters.in(List.of("firstName"), List.of(List.of("a"), new int[] { 5 }));
        final String[] columns = { "firstName", "first_name", "FIRST_NAME", "firstName" };
        final CqlBuilder.Dsl[] positional = { PSB, PSC, PAC, PLC };
        final CqlBuilder.Dsl[] named = { NSB, NSC, NAC, NLC };

        for (int i = 0; i < columns.length; i++) {
            assertEquals("DELETE FROM t WHERE (" + columns[i] + ", \"Q\") IN ((?, ?), (?, ?))", positional[i].deleteFrom("t").where(in).build().query());
            assertEquals("DELETE FROM t WHERE " + columns[i] + " IN (?, ?)", positional[i].deleteFrom("t").where(one).build().query());

            final SP sp = named[i].deleteFrom("t").where(in).build();
            assertEquals("DELETE FROM t WHERE (" + columns[i] + ", \"Q\") IN ((:firstName1, :Q_1), (:firstName2, :Q_2))", sp.query());
            assertEquals(List.of("a", 1, "b", 2), sp.parameters());
            assertEquals("DELETE FROM t WHERE " + columns[i] + " IN (:firstName1, :firstName2)", named[i].deleteFrom("t").where(one).build().query());
        }

        final byte[] bytes = { 1, 2 };
        final Date date = new Date(0);
        final Condition mutable = Filters.in(List.of("a", "b"), List.of(List.of(bytes, date), List.of(Filters.expr("now()"), 3)));
        bytes[0] = 9;
        date.setTime(5);

        final SP mutableSp = NSC.select("id").from("t").where(mutable).build();
        assertEquals("SELECT id FROM t WHERE (a, b) IN ((:a1, :b1), (now(), :b2))", mutableSp.query());
        assertEquals(3, mutableSp.parameters().size());
        assertArrayEquals(new byte[] { 1, 2 }, (byte[]) mutableSp.parameters().get(0));
        assertEquals(new Date(0), mutableSp.parameters().get(1));
        assertEquals(3, mutableSp.parameters().get(2));
        assertEquals("SELECT id FROM t WHERE (a, b) IN ((0x0102, '1970-01-01T00:00:00Z'), (now(), 3))",
                SCCB.select("id").from("t").where(mutable).build().query());

        final List<List<Integer>> singleRow = List.of(List.of(1, 2));
        final List<Condition> rejected = List.of(Filters.not(Filters.in(List.of("a", "b"), singleRow)), Filters.notIn(List.of("a", "b"), singleRow),
                Filters.or(Filters.in(List.of("a", "b"), singleRow)), Filters.in(List.of("a", "b--"), singleRow), Filters.in(List.of("a", "b;"), singleRow),
                Filters.in(List.of("a", "b"), List.of(List.of(1, Filters.subQuery("SELECT x FROM y")))));

        for (final Condition condition : rejected) {
            final CqlBuilder select = PSC.select("id").from("t");
            assertThrows(IllegalArgumentException.class, () -> select.where(Filters.and(Filters.eq("id", 1), condition)), condition::toString);
            final SP sp = select.where(Filters.eq("id", 7)).build();
            assertEquals("SELECT id FROM t WHERE id = ?", sp.query());
            assertEquals(List.of(7), sp.parameters());
        }

        final CqlBuilder update = NSC.update("t").set("a").where("id = 1");
        assertThrows(IllegalArgumentException.class, () -> update.onlyIf(Filters.and(Filters.eq("c", 1), Filters.in(List.of("a", "b"), singleRow))));
        assertEquals("UPDATE t SET a = :a WHERE id = 1 IF EXISTS", update.ifExists().build().query());

        final CqlBuilder directIf = PSC.update("t").set("a").where(Filters.eq("id", 1));
        assertThrows(IllegalArgumentException.class, () -> directIf.onlyIf(Filters.in(List.of("c1", "c2"), List.of(List.of(1, 2)))));
        assertEquals("UPDATE t SET a = ? WHERE id = ? IF c1 IN (?)", directIf.onlyIf(Filters.in("c1", List.of(1))).build().query());
    }

    // ---- Unsupported SQL predicates (OR, BETWEEN, NOT IN, IS NULL, NOT, subqueries) ----

    @Test
    public void unsupportedSqlPredicatesAndSubQueriesFailFast() {
        final SubQuery sub = Filters.subQuery(SUB_SELECT);
        final SubQuery tableSub = Filters.subQuery("account", N.asList("id"), Filters.eq("status", "A"));
        final SubQuery nullCondSub = Filters.subQuery("account", N.asList("id"), (Condition) null);

        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.select("id").from("account").where(Filters.or(Filters.eq("a", 1), Filters.eq("b", 2)))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.select("id").from("account").where(Filters.and(Filters.eq("a", 1), Filters.or(Filters.eq("b", 2), Filters.eq("c", 3))))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account").where(Filters.between("age", 18, 65))),
                () -> assertThrows(IllegalArgumentException.class, () -> NSC.select("id").from("account").where(Filters.between("o.orderDate", "a", "b"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account").where(Filters.notBetween("age", 18, 65))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account").where(Filters.notIn("id", N.asList(1, 2, 3)))),
                () -> assertThrows(IllegalArgumentException.class, () -> NSC.select("id").from("account").where(Filters.notIn("id", N.asList(1, 2, 3)))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account").where(Filters.isNull("name"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account").where(Filters.isNotNull("name"))),
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account").where(Filters.not(Filters.eq("status", "X"))))
                                .getMessage()
                                .contains("does not support composable predicate")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account").where(Filters.in("id", tableSub))),
                () -> assertThrows(IllegalArgumentException.class, () -> NSC.select("id").from("account").where(Filters.in("id", tableSub))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account").where(Filters.in("id", nullCondSub))),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.select("id")
                                .from("account")
                                .where(new InSubQuery(N.asList("a", "b"), new SubQuery("t", N.asList("x", "y"), Filters.eq("z", 1))))),
                subQueryMessage("sub-query", () -> PSC.select("id").from("t").where(Filters.eq("id", sub))),
                subQueryMessage("IN (sub-query)", () -> PSC.select("id").from("t").where(Filters.in("id", sub))),
                subQueryMessage("NOT IN (sub-query)", () -> PSC.select("id").from("t").where(Filters.notIn("id", sub))),
                subQueryMessage("NOT IN", () -> PSC.select("id").from("t").where(Filters.notIn("id", Arrays.asList(1, 2)))));
    }

    // ---- Unsupported SQL clauses (OFFSET, HAVING, FETCH, FOR UPDATE, set ops, directed GROUP BY, DISTINCT ON/ROW, write LIMIT/ORDER BY, toSubQuery) ----

    @Test
    public void offsetIsRejectedOnEveryPath() {
        assertAll(unsupported("OFFSET", () -> PSC.select("id").from("t").limit(10, 5)), unsupported("OFFSET", () -> PSC.select("id").from("t").limit(10, 0)),
                unsupported("OFFSET", () -> SCCB.select("id").from("t").limit(10, 5)), unsupported("OFFSET", () -> PSC.select("id").from("t").offset(5)),
                unsupported("OFFSET", () -> PSC.select("id").from("t").limit(10).offset(5)),
                unsupported("OFFSET", () -> PSC.select("id").from("t").offsetRows(5)),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Filters.limit(10, 5))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Filters.limit("LIMIT 10 OFFSET 5"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Filters.limit("5, 10"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(new Limit("20, 10"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Filters.limit("OFFSET 5 ROWS FETCH NEXT 10 ROWS ONLY"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(new Limit("OFFSET 5 ROWS FETCH NEXT 20 ROWS ONLY"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Filters.limit("LIMIT 10 OFFSET 99999999999"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Filters.limit("99999999999, 10"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Filters.limit("LIMIT 10 OFFSET 0"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Filters.limit("0, 10"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").appendIf(true, Filters.limit("OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Filters.limit("LIMIT 99999999999 OFFSET 0"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Criteria.builder().limit("LIMIT 10 OFFSET 0").build())),
                invalid("OFFSET", () -> PSC.renderCondition(Filters.limit("LIMIT 10 OFFSET 0"), null)),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Filters.limit("OFFSET 99999999999 ROWS FETCH NEXT 10 ROWS ONLY"))),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Criteria.builder().where(Filters.eq("id", 1)).limit(10, 5).build())),
                invalid("OFFSET", () -> PSC.select("id").from("t").append(Criteria.builder().limit("LIMIT 10 OFFSET 99999999999").build())),
                invalid("OFFSET", () -> PSC.select("id").from("t").appendIf(true, Filters.limit(10, 5))),
                invalid("OFFSET", () -> PSC.renderCondition(Filters.limit(1, 2), null)));
    }

    @Test
    public void havingIsRejectedOnEveryPath() {
        assertAll(unsupported("HAVING", () -> PSC.select("id").from("t").groupBy("id").having("COUNT(*) > 1")),
                unsupported("HAVING", () -> PSC.select("id").from("t").groupBy("id").having(Filters.gt("cnt", 1))),
                unsupported("HAVING", () -> SCCB.select("id").from("t").groupBy("id").having(Filters.gt("cnt", 1))),
                invalid("HAVING", () -> PSC.select("id").from("t").groupBy("id").append(Filters.having(Filters.gt("cnt", 1)))),
                invalid("HAVING", () -> PSC.select("id").from("t").groupBy("id").append(Filters.having("COUNT(*) > 1"))),
                invalid("HAVING", () -> PSC.select("id").from("t").groupBy("id").appendIf(true, Filters.having(Filters.gt("cnt", 1)))),
                invalid("HAVING", () -> PSC.select("id").from("t").groupBy("id").appendIfOrElse(false, Filters.limit(1), Filters.having(Filters.gt("cnt", 1)))),
                invalid("HAVING", () -> PSC.select("id").from("t").append(Criteria.builder().groupBy("id").having(Filters.gt("cnt", 1)).build())),
                invalid("HAVING", () -> PSC.select("id").from("t").append(Criteria.builder().groupBy("id").having("COUNT(*) > 1").build())),
                invalid("HAVING", () -> PSC.renderCondition(Filters.having(Filters.gt("cnt", 1)), null)));
    }

    @Test
    public void plainLimitStillWorksAndRejectedOffsetOrHavingLeavesBuilderUnchanged() {
        final CqlBuilder rejected = PSC.select("id").from("t");
        assertThrows(IllegalArgumentException.class, () -> rejected.append(Criteria.builder().where(Filters.eq("id", 1)).limit(10, 5).build()));
        assertThrows(UnsupportedOperationException.class, () -> rejected.limit(10, 5));
        assertThrows(UnsupportedOperationException.class, () -> rejected.having("COUNT(*) > 1"));

        final CqlBuilder closed = PSC.select("id").from("t");
        closed.build();

        assertAll(() -> assertEquals("SELECT id FROM t LIMIT 10", PSC.select("id").from("t").limit(10).build().query()),
                () -> assertEquals("SELECT id FROM t LIMIT 10", SCCB.select("id").from("t").limit(10).build().query()),
                () -> assertEquals("SELECT id FROM t LIMIT 10", PSC.select("id").from("t").append(Filters.limit(10)).build().query()),
                () -> assertEquals("SELECT id FROM t LIMIT 10", PSC.select("id").from("t").append(Filters.limit(10, 0)).build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY id LIMIT 3", PSC.select("id").from("t").groupBy("id").limit(3).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE id = ? LIMIT 10",
                        rejected.append(Criteria.builder().where(Filters.eq("id", 1)).limit(10).build()).build().query()),
                () -> assertThrows(IllegalStateException.class, () -> closed.limit(10, 5)),
                () -> assertThrows(IllegalStateException.class, () -> closed.offset(5)),
                () -> assertThrows(IllegalStateException.class, () -> closed.offsetRows(5)),
                () -> assertThrows(IllegalStateException.class, () -> closed.having("x > 1")),
                () -> assertThrows(IllegalStateException.class, () -> closed.having(Filters.gt("x", 1))),
                () -> assertThrows(IllegalStateException.class, () -> closed.append(Filters.having(Filters.gt("x", 1)))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").append((Condition) null)));
    }

    @Test
    public void fetchAndForUpdateAreRejectedOnEveryPath() {
        final CqlBuilder closed = PSC.select("id").from("t");
        closed.build();

        final Condition forUpdateCondition = new Condition() {
            @Override
            public Operator operator() {
                return Operator.FOR_UPDATE;
            }

            @Override
            public String toSql(final NamingPolicy namingPolicy) {
                return "FOR UPDATE";
            }

            @Override
            public ImmutableList<Object> parameters() {
                return ImmutableList.empty();
            }
        };

        final CqlBuilder select = PSC.select("id").from("t");
        final IllegalArgumentException cellError = assertThrows(IllegalArgumentException.class, () -> select.append(new ForUpdateCell(Filters.eq("id", 1))));
        assertTrue(cellError.getMessage().contains("does not support FOR UPDATE"), cellError.getMessage());
        assertEquals("SELECT id FROM t", select.build().query());

        assertAll(unsupported("FETCH", () -> PSC.select("id").from("t").fetchFirstRows(10)),
                unsupported("FETCH", () -> PSC.select("id").from("t").fetchNextRows(10)),
                unsupported("FETCH", () -> SCCB.select("id").from("t").fetchFirstRows(10)),
                invalid("FETCH", () -> PSC.select("id").from("t").append(Filters.limit("FETCH FIRST 99999999999 ROWS ONLY"))),
                invalid("FETCH", () -> PSC.select("id").from("t").append(Criteria.builder().limit("FETCH NEXT 99999999999 ROWS ONLY").build())),
                () -> assertEquals("SELECT id FROM t LIMIT 10", PSC.select("id").from("t").append(Filters.limit("FETCH FIRST 10 ROWS ONLY")).build().query()),
                () -> assertThrows(IllegalStateException.class, () -> closed.fetchFirstRows(10)),
                () -> assertThrows(IllegalStateException.class, () -> closed.fetchNextRows(10)),
                unsupported("FOR UPDATE", () -> PSC.select("id").from("t").forUpdate()),
                unsupported("FOR UPDATE", () -> SCCB.select("id").from("t").where(Filters.eq("id", 1)).forUpdate()),
                invalid("FOR UPDATE", () -> PSC.select("value").from("items").append(forUpdateCondition)),
                () -> assertThrows(IllegalStateException.class, closed::forUpdate),
                () -> assertThrows(UnsupportedOperationException.class, () -> PSC.select("a").from("t").toSubQuery()),
                () -> assertThrows(IllegalStateException.class, closed::toSubQuery));
    }

    @Test
    public void setOperationsAreRejectedOnEveryPath() {
        final CqlBuilder closed = PSC.select("id").from("t");
        closed.build();
        final List<String> cols = Arrays.asList("id");

        assertAll(unsupported("UNION", () -> PSC.select("id").from("t").union(SUB_SELECT)),
                unsupported("UNION", () -> PSC.select("id").from("t").union(PSC.select("id").from("u"))),
                unsupported("UNION", () -> PSC.select("id").from("t").unionSelect(cols)),
                unsupported("UNION ALL", () -> PSC.select("id").from("t").unionAll(SUB_SELECT)),
                unsupported("UNION ALL", () -> PSC.select("id").from("t").unionAll(PSC.select("id").from("u"))),
                unsupported("UNION ALL", () -> PSC.select("id").from("t").unionAllSelect(cols)),
                unsupported("INTERSECT", () -> PSC.select("id").from("t").intersect(SUB_SELECT)),
                unsupported("INTERSECT", () -> PSC.select("id").from("t").intersect(PSC.select("id").from("u"))),
                unsupported("INTERSECT", () -> PSC.select("id").from("t").intersectSelect(cols)),
                unsupported("EXCEPT", () -> PSC.select("id").from("t").except(SUB_SELECT)),
                unsupported("EXCEPT", () -> PSC.select("id").from("t").except(PSC.select("id").from("u"))),
                unsupported("EXCEPT", () -> PSC.select("id").from("t").exceptSelect(cols)),
                unsupported("MINUS", () -> PSC.select("id").from("t").minus(SUB_SELECT)),
                unsupported("MINUS", () -> PSC.select("id").from("t").minus(PSC.select("id").from("u"))),
                unsupported("MINUS", () -> PSC.select("id").from("t").minusSelect(cols)),
                unsupported("UNION", () -> SCCB.select("id").from("t").union(SUB_SELECT)),
                invalid("UNION", () -> PSC.select("id").from("t").append(Filters.union(Filters.subQuery(SUB_SELECT)))),
                invalid("UNION ALL", () -> PSC.select("id").from("t").append(Filters.unionAll(Filters.subQuery(SUB_SELECT)))),
                invalid("INTERSECT", () -> PSC.select("id").from("t").append(Filters.intersect(Filters.subQuery(SUB_SELECT)))),
                invalid("EXCEPT", () -> PSC.select("id").from("t").append(Filters.except(Filters.subQuery(SUB_SELECT)))),
                invalid("MINUS", () -> PSC.select("id").from("t").append(Filters.minus(Filters.subQuery(SUB_SELECT)))),
                invalid("UNION", () -> PSC.select("id").from("t").appendIf(true, Filters.union(Filters.subQuery(SUB_SELECT)))),
                invalid("UNION", () -> PSC.select("id").from("t").appendIfOrElse(true, Filters.union(Filters.subQuery(SUB_SELECT)), Filters.limit(1))),
                invalid("EXCEPT", () -> PSC.select("id").from("t").appendIfOrElse(false, Filters.limit(1), Filters.except(Filters.subQuery(SUB_SELECT)))),
                invalid("UNION",
                        () -> PSC.select("id").from("t").append(Criteria.builder().where(Filters.eq("id", 1)).union(Filters.subQuery(SUB_SELECT)).build())),
                invalid("MINUS", () -> PSC.select("id").from("t").append(Criteria.builder().minus(Filters.subQuery(SUB_SELECT)).build())),
                invalid("INTERSECT", () -> PSC.renderCondition(Filters.intersect(Filters.subQuery(SUB_SELECT)), null)),
                invalid("UNION ALL", () -> PSC.renderCondition(Criteria.builder().unionAll(Filters.subQuery(SUB_SELECT)).build(), null)),
                () -> assertThrows(IllegalStateException.class,
                        () -> PSC.renderCondition(Criteria.builder().distinct().where(Filters.eq("a", 1)).build(), null)),
                () -> assertThrows(IllegalStateException.class, () -> closed.union(SUB_SELECT)),
                () -> assertThrows(IllegalStateException.class, () -> closed.unionAllSelect(cols)),
                () -> assertThrows(IllegalStateException.class, () -> closed.minus(PSC.select("id").from("u"))),
                () -> assertThrows(IllegalStateException.class, () -> closed.append(Filters.union(Filters.subQuery(SUB_SELECT)))));
    }

    @Test
    public void groupByWithSortDirectionIsRejectedOnEveryPath() throws ReflectiveOperationException {
        final String keyword = "GROUP BY with a sort direction";
        final CqlBuilder closed = PSC.select("id").from("t");
        closed.build();
        final Map<String, SortDirection> groupings = new LinkedHashMap<>();
        groupings.put("a", SortDirection.ASC);
        groupings.put("b", SortDirection.DESC);

        final Method hasSortDirection = CqlBuilder.class.getDeclaredMethod("hasSortDirection", Condition.class);
        hasSortDirection.setAccessible(true);
        assertEquals(Boolean.FALSE, hasSortDirection.invoke(null, new Object[] { null }));

        final CqlBuilder blankGroupBy = PSC.select("id").from("t");
        assertEquals("Unsupported condition:    ",
                assertThrows(IllegalArgumentException.class, () -> blankGroupBy.append(new GroupByClause(new TextCondition("   ")))).getMessage());
        assertEquals("SELECT id FROM t", blankGroupBy.build().query());

        assertAll(unsupported(keyword, () -> PSC.select("id").from("t").groupBy("a", SortDirection.DESC)),
                unsupported(keyword, () -> PSC.select("id").from("t").groupBy(Arrays.asList("a", "b"), SortDirection.ASC)),
                unsupported(keyword, () -> PSC.select("id").from("t").groupBy(groupings)),
                unsupported(keyword, () -> SCCB.select("id").from("t").groupBy("a", SortDirection.ASC)),
                unsupported(keyword, () -> PSC.select("a").from("t").groupByAsc("a")),
                unsupported(keyword, () -> PSC.select("a").from("t").groupByAsc("a", "b")),
                unsupported(keyword, () -> PSC.select("a").from("t").groupByAsc(N.asList("a"))),
                unsupported(keyword, () -> PSC.select("a").from("t").groupByDesc("a")),
                unsupported(keyword, () -> PSC.select("a").from("t").groupByDesc("a", "b")),
                unsupported(keyword, () -> PSC.select("a").from("t").groupByDesc(N.asList("a"))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupByDesc("a"))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupByAsc("a", "b"))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy("a", SortDirection.ASC))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy(Arrays.asList("a", "b"), SortDirection.DESC))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy(groupings))),
                invalid(keyword, () -> PSC.select("id").from("t").append(new GroupBy(Filters.expr("category DESC , brand")))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy(Filters.expr("floor(ts, 1h), a desc")))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy("a\nDESC"))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy("a\r\nasc"))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy("a" + (char) 0xA0 + "desc"))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy("a\fDesc"))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy("a \nDESC \n"))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy(Filters.expr("a\nDESC")))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Filters.groupBy(Filters.expr("floor(ts, 1h),\nb\tASC")))),
                invalid(keyword, () -> SCCB.select("id").from("t").append(Filters.groupBy("a\nDESC"))),
                invalid(keyword, () -> PSC.select("id").from("t").append(Criteria.builder().groupBy("a\nDESC").build())),
                invalid(keyword, () -> PSC.renderCondition(Filters.groupBy("a" + (char) 0x2007 + "desc"), null)),
                invalid(keyword, () -> PSC.select("id").from("t").appendIf(true, Filters.groupByDesc("a"))),
                invalid(keyword, () -> PSC.select("id").from("t").appendIfOrElse(true, Filters.groupByDesc("a"), Filters.groupBy("a"))),
                invalid(keyword,
                        () -> PSC.select("id").from("t").append(Criteria.builder().where(Filters.eq("id", 1)).groupBy("a", SortDirection.DESC).build())),
                invalid(keyword, () -> PSC.select("id").from("t").append(Criteria.builder().groupByDesc("a", "b").build())),
                invalid(keyword, () -> PSC.renderCondition(Filters.groupByDesc("a"), null)),
                invalid(keyword, () -> PSC.renderCondition(Criteria.builder().groupBy(groupings).build(), null)),
                () -> assertThrows(IllegalStateException.class, () -> closed.groupBy("a", SortDirection.DESC)),
                () -> assertThrows(IllegalStateException.class, () -> closed.groupBy(Arrays.asList("a"), SortDirection.DESC)),
                () -> assertThrows(IllegalStateException.class, () -> closed.groupBy(groupings)),
                () -> assertThrows(IllegalStateException.class, () -> closed.groupByAsc("a")),
                () -> assertThrows(IllegalStateException.class, () -> closed.groupByDesc("a", "b")));
    }

    @Test
    public void supportedClausesRenderAndJoinPassesThrough() {
        final CqlBuilder rejected = PSC.select("id").from("t");
        assertThrows(IllegalArgumentException.class, () -> rejected.append(Filters.groupByDesc("a")));
        assertThrows(IllegalArgumentException.class, () -> rejected.append(Filters.union(Filters.subQuery(SUB_SELECT))));
        assertThrows(UnsupportedOperationException.class, () -> rejected.groupBy("a", SortDirection.DESC));
        assertThrows(UnsupportedOperationException.class, () -> rejected.union(SUB_SELECT));
        assertThrows(UnsupportedOperationException.class, rejected::forUpdate);

        assertAll(() -> assertEquals("SELECT id FROM t GROUP BY a, b", PSC.select("id").from("t").groupBy("a", "b").build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY a, b", PSC.select("id").from("t").groupBy(Arrays.asList("a", "b")).build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY a, b", PSC.select("id").from("t").append(Filters.groupBy("a", "b")).build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY a, b",
                        PSC.select("id").from("t").append(Filters.groupBy(Arrays.asList("a", "b"))).build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY floor(ts, 1h), a",
                        PSC.select("id").from("t").append(Filters.groupBy(Filters.expr("floor(ts, 1h), a"))).build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY floor(ts, 1h)",
                        PSC.select("id").from("t").append(Filters.groupBy(Filters.expr("floor(ts, 1h)"))).build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY a, b", PSC.select("id").from("t").append(Filters.groupBy("a, b")).build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY a, b", PSC.select("id").from("t").append(Filters.groupBy(Filters.expr("a,\nb"))).build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY descending", PSC.select("id").from("t").append(Filters.groupBy("descending")).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE id = ? GROUP BY a, b LIMIT 10",
                        PSC.select("id").from("t").append(Criteria.builder().where(Filters.eq("id", 1)).groupBy("a", "b").limit(10).build()).build().query()),
                () -> assertEquals("GROUP BY a, b", PSC.renderCondition(Filters.groupBy("a", "b"), null).build().query()),
                () -> assertEquals("SELECT id FROM t ORDER BY a DESC", PSC.select("id").from("t").orderBy("a", SortDirection.DESC).build().query()),
                () -> assertEquals("SELECT a FROM t JOIN u ON t.id = u.id", PSC.select("a").from("t").join("u").on("t.id = u.id").build().query()),
                () -> assertEquals("SELECT a FROM t INNER JOIN u ON t.id = u.id", SCCB.select("a").from("t").innerJoin("u").on("t.id = u.id").build().query()),
                () -> assertEquals("SELECT id FROM t WHERE id = ? LIMIT 1",
                        PSC.select("id").from("t").where(Filters.eq("id", 1)).appendIfOrElse(true, Filters.limit(1), Filters.limit(2)).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE id = ? LIMIT 2",
                        PSC.select("id").from("t").where(Filters.eq("id", 1)).appendIfOrElse(false, Filters.limit(1), Filters.limit(2)).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE id = ?",
                        PSC.select("id").from("t").appendIfOrElse(true, Filters.eq("id", 1), Filters.union(Filters.subQuery(SUB_SELECT))).build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY a", rejected.groupBy("a").build().query()));
    }

    @Test
    public void distinctOnAndDistinctRowAreRejectedOnEveryPath() {
        final CqlBuilder closed = PSC.select("id").from("t");
        closed.build();
        final CqlBuilder rejected = PSC.select("id").from("t");
        assertThrows(UnsupportedOperationException.class, () -> rejected.distinctOn("id"));
        assertThrows(UnsupportedOperationException.class, rejected::distinctRow);
        assertThrows(IllegalArgumentException.class, () -> rejected.append(Criteria.builder().distinctOn("id").where(Filters.eq("id", 1)).build()));

        assertAll(unsupported("DISTINCT ON", () -> PSC.select("id").from("t").distinctOn("id")),
                unsupported("DISTINCT ON", () -> PSC.select("id").distinctOn("id")),
                unsupported("DISTINCT ON", () -> PSC.select("id").from("t").distinctOn("")),
                unsupported("DISTINCT ON", () -> SCCB.select("id").from("t").distinctOn("id, name")),
                unsupported("DISTINCTROW", () -> PSC.select("id").from("t").distinctRow()), unsupported("DISTINCTROW", () -> PSC.select("id").distinctRow()),
                invalid("DISTINCT ON", () -> PSC.select("id").from("t").append(Criteria.builder().distinctOn("id").where(Filters.eq("id", 1)).build())),
                invalid("DISTINCT ON", () -> PSC.select("id").from("t").appendIf(true, Criteria.builder().selectModifier("distinct on (id)").build())),
                invalid("DISTINCTROW", () -> PSC.select("id").from("t").append(Criteria.builder().distinctRow().build())),
                invalid("DISTINCTROW", () -> PSC.renderCondition(Criteria.builder().distinctRow().where(Filters.eq("id", 1)).build(), null)),
                () -> assertThrows(IllegalStateException.class, () -> closed.distinctOn("id")),
                () -> assertThrows(IllegalStateException.class, closed::distinctRow),
                () -> assertEquals("SELECT DISTINCT id FROM t", PSC.select("id").from("t").distinct().build().query()),
                () -> assertEquals("SELECT DISTINCT id FROM t WHERE id = ?",
                        PSC.select("id").from("t").append(Criteria.builder().distinct().where(Filters.eq("id", 1)).build()).build().query()),
                () -> assertEquals("SELECT JSON id FROM t", PSC.select("id").from("t").selectModifier("JSON").build().query()),
                () -> assertEquals("SELECT id FROM t", rejected.build().query()));
    }

    @Test
    public void limitAndOrderByAreRejectedOnUpdateAndDelete() {
        final Map<String, SortDirection> orders = new LinkedHashMap<>();
        orders.put("a", SortDirection.DESC);
        final CqlBuilder update = PSC.update("t").set("a").where(Filters.eq("id", 1));
        assertThrows(IllegalStateException.class, () -> update.limit(5));
        assertThrows(IllegalStateException.class, () -> update.append(Criteria.builder().orderBy("a").limit(5).build()));
        final CqlBuilder delete = PSC.deleteFrom("t");
        assertThrows(IllegalStateException.class, () -> delete.limit(5));
        final CqlBuilder closed = PSC.update("t").set("a").where(Filters.eq("id", 1));
        closed.build();

        assertAll(notOnWrite("LIMIT", () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).limit(5)),
                notOnWrite("LIMIT", () -> PSC.deleteFrom("t").where(Filters.eq("id", 1)).limit(5)),
                notOnWrite("LIMIT", () -> PSC.delete("a").from("t").where(Filters.eq("id", 1)).limit(5)),
                notOnWrite("LIMIT", () -> PSC.deleteFrom("t").where(Filters.eq("id", 1)).ifExists().limit(5)),
                notOnWrite("LIMIT", () -> SCCB.update("t").set("a", 1).where(Filters.eq("id", 1)).append(Filters.limit(5))),
                notOnWrite("LIMIT", () -> PSC.deleteFrom("t").where(Filters.eq("id", 1)).appendIf(true, Filters.limit(5))),
                notOnWrite("LIMIT", () -> PSC.deleteFrom("t").append(Criteria.builder().where(Filters.eq("id", 1)).limit(5).build())),
                notOnWrite("ORDER BY", () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).orderBy("a")),
                notOnWrite("ORDER BY", () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).orderBy("a", SortDirection.DESC)),
                notOnWrite("ORDER BY", () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).orderByDesc("a", "b")),
                notOnWrite("ORDER BY", () -> PSC.deleteFrom("t").where(Filters.eq("id", 1)).orderBy(Arrays.asList("a", "b"))),
                notOnWrite("ORDER BY", () -> PSC.deleteFrom("t").where(Filters.eq("id", 1)).orderBy(orders)),
                notOnWrite("ORDER BY", () -> PSC.deleteFrom("t").where(Filters.eq("id", 1)).append(Filters.orderBy("a"))),
                notOnWrite("ORDER BY", () -> PSC.update("t").set("a").where(Filters.eq("id", 1)).append(Criteria.builder().orderBy("a").build())),
                () -> assertThrows(IllegalStateException.class, () -> closed.limit(5)),
                () -> assertThrows(IllegalStateException.class, () -> closed.orderBy("a")),
                () -> assertEquals("UPDATE t SET a = ? WHERE id = ? IF EXISTS", update.ifExists().build().query()),
                () -> assertEquals("DELETE FROM t WHERE id = ?", delete.where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE id = ? ORDER BY a DESC LIMIT 5",
                        PSC.select("id").from("t").where(Filters.eq("id", 1)).orderBy("a", SortDirection.DESC).limit(5).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE id = ? ORDER BY a LIMIT 5",
                        PSC.select("id").from("t").append(Criteria.builder().where(Filters.eq("id", 1)).orderBy("a").limit(5).build()).build().query()));
    }

    // ---- Helpers & fixtures ----

    private static Executable unsupported(final String keyword, final Executable call) {
        return rejected(UnsupportedOperationException.class, keyword, call);
    }

    private static Executable invalid(final String keyword, final Executable call) {
        return rejected(IllegalArgumentException.class, keyword, call);
    }

    private static Executable rejected(final Class<? extends RuntimeException> type, final String keyword, final Executable call) {
        return () -> {
            final RuntimeException e = assertThrows(type, call);
            assertTrue(e.getMessage().contains("does not support " + keyword), e.getMessage());
        };
    }

    private static Executable notOnWrite(final String clause, final Executable call) {
        return () -> {
            final IllegalStateException e = assertThrows(IllegalStateException.class, call);
            assertTrue(e.getMessage().contains("'" + clause + "' is only valid for SELECT statements"), e.getMessage());
        };
    }

    private static Executable subQueryMessage(final String rejected, final Executable call) {
        return () -> assertEquals("Cassandra CQL does not support NOT IN or sub-queries: " + rejected,
                assertThrows(IllegalArgumentException.class, call).getMessage());
    }

    private static final class ForUpdateCell extends Cell {
        ForUpdateCell(final Condition condition) {
            super(Operator.FOR_UPDATE, condition);
        }
    }

    private static final class GroupByClause extends Clause {
        GroupByClause(final Condition condition) {
            super(Operator.GROUP_BY, condition);
        }
    }

    private static final class TextCondition extends AbstractCondition {
        private final String text;

        TextCondition(final String text) {
            super(Operator.EQUAL);
            this.text = text;
        }

        @Override
        public ImmutableList<Object> parameters() {
            return ImmutableList.empty();
        }

        @Override
        public String toSql(final NamingPolicy namingPolicy) {
            return text;
        }
    }
}
