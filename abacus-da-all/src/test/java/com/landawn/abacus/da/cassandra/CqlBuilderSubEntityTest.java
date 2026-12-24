/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SortDirection;
import com.landawn.abacus.query.condition.Condition;

import lombok.Data;

/** A sub-entity property stands for several columns of another table, so only a select list can hold it. */
class CqlBuilderSubEntityTest {

    @Data
    public static class Addr {
        private String street;
        private String city;
    }

    @Data
    public static class Person {
        @Id
        private long id;
        private String firstName;
        private Addr home;
        @Column("work_addr")
        private Addr work;
    }

    @Test
    void relationsRejectASubEntityProperty() {
        final List<Condition> conditions = List.of(Filters.eq("home", 1), Filters.eq(" home ", 1), Filters.in("home", List.of(1)),
                Filters.in(List.of("id", "home"), List.of(List.of(1, 2))), Filters.and(Filters.eq("id", 1), Filters.gt("home", 1)));

        for (final Condition condition : conditions) {
            final CqlBuilder select = PSC.select("firstName").from("t", Person.class);
            final var error = assertThrows(IllegalArgumentException.class, () -> select.where(condition));
            assertTrue(error.getMessage().contains("names a sub-entity"), error::getMessage);

            // nothing was rendered: the builder is still usable
            assertEquals("SELECT first_name AS \"firstName\" FROM t WHERE id = ?", select.where(Filters.eq("id", 1)).build().query());
        }

        assertThrows(IllegalArgumentException.class, () -> PSC.update(Person.class).set("firstName").where("id = 1").onlyIf(Filters.eq("home", 1)));
    }

    @Test
    void relationsAcceptASubEntityColumnAndAMappedProperty() {
        assertEquals("SELECT id AS \"id\" FROM t WHERE addr.street = ? AND work_addr = ?",
                PSC.select("id").from("t", Person.class).where(Filters.and(Filters.eq("home.street", "s"), Filters.eq("work", "w"))).build().query());
        assertEquals("SELECT id FROM t WHERE home = ?", PSC.select("id").from("t").where(Filters.eq("home", 1)).build().query());
    }

    @Test
    void batchInsertRejectsSubEntityTargetsAsSingleRowInsertDoes() {
        for (final String column : List.of("home", "home.street", " home ")) {
            final Map<String, Object> row = Map.of(column, "x");
            final var single = assertThrows(IllegalArgumentException.class, () -> PSC.insert(row).into("t", Person.class));
            final var batch = assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(List.of(row, row)).into("t", Person.class));

            assertEquals(single.getMessage(), batch.getMessage());
        }

        assertEquals("BEGIN BATCH INSERT INTO t (work_addr) VALUES (:work_0); APPLY BATCH",
                NSC.batchInsert(List.of(Map.of("work", "x"))).into("t", Person.class).build().query());
        assertEquals("BEGIN BATCH INSERT INTO t (home) VALUES (?); APPLY BATCH", PSC.batchInsert(List.of(Map.of("home", "x"))).into("t").build().query());
    }

    @Test
    void orderByAndGroupByRejectASubEntityProperty() {
        final List<UnaryOperator<CqlBuilder>> calls = List.of(b -> b.orderBy("home"), b -> b.orderBy(" home "), b -> b.orderBy("id", "home"),
                b -> b.orderBy(List.of("id", "home")), b -> b.orderBy("home", SortDirection.DESC), b -> b.orderBy(List.of("id", "home"), SortDirection.ASC),
                b -> b.orderBy(Map.of("home", SortDirection.DESC)), b -> b.orderByAsc("home"), b -> b.orderByAsc("id", "home"),
                b -> b.orderByAsc(List.of("home")), b -> b.orderByDesc("home"), b -> b.orderByDesc("id", "home"), b -> b.orderByDesc(List.of("home")),
                b -> b.groupBy("home"), b -> b.groupBy("id", "home"), b -> b.groupBy(List.of("id", "home")));

        for (int i = 0; i < calls.size(); i++) {
            final UnaryOperator<CqlBuilder> call = calls.get(i);
            final CqlBuilder select = PSC.select("id").from("t", Person.class);
            final var error = assertThrows(IllegalArgumentException.class, () -> call.apply(select), "call #" + i);
            assertTrue(error.getMessage().contains("names a sub-entity"), error::getMessage);

            // neither the text nor the claimed clause is kept
            assertEquals("SELECT id AS \"id\" FROM t GROUP BY id ORDER BY id DESC", select.groupBy("id").orderBy("id", SortDirection.DESC).build().query(),
                    "call #" + i);
        }
    }

    @Test
    void orderByAndGroupByAcceptASubEntityColumnAndAMappedProperty() {
        final String prefix = "SELECT id AS \"id\" FROM t ";

        assertEquals(prefix + "GROUP BY addr.street, work_addr ORDER BY addr.street, work_addr",
                PSC.select("id").from("t", Person.class).groupBy("home.street", "work").orderBy("home.street", "work").build().query());
        assertEquals(prefix + "ORDER BY work_addr DESC", PSC.select("id").from("t", Person.class).orderByDesc("work").build().query());
        assertEquals(prefix + "ORDER BY addr.street ASC, work_addr ASC",
                PSC.select("id").from("t", Person.class).orderBy(List.of("home.street", "work"), SortDirection.ASC).build().query());
        assertEquals(prefix + "ORDER BY addr.street DESC",
                PSC.select("id").from("t", Person.class).orderBy(Map.of("home.street", SortDirection.DESC)).build().query());
        assertEquals("SELECT id FROM t ORDER BY home DESC", PSC.select("id").from("t").orderByDesc("home").build().query());
    }

    @Test
    void directionalOrderByKeepsTheParentErrors() {
        final CqlBuilder select = PSC.select("id").from("t", Person.class);

        assertThrows(IllegalArgumentException.class, () -> select.orderBy("id", (SortDirection) null));
        assertThrows(IllegalArgumentException.class, () -> select.orderBy((List<String>) null, SortDirection.ASC));
        assertThrows(IllegalArgumentException.class, () -> select.orderBy((Map<String, SortDirection>) null));

        select.orderBy("id", SortDirection.ASC);
        assertThrows(IllegalStateException.class, () -> select.orderBy("home", SortDirection.ASC));

        select.build();
        assertThrows(IllegalStateException.class, () -> select.orderBy("home", SortDirection.ASC));
        assertThrows(IllegalStateException.class, () -> select.orderBy((List<String>) null, SortDirection.ASC));
        assertThrows(IllegalStateException.class, () -> select.orderBy(Map.of("home", SortDirection.ASC)));
    }

    @Test
    void columnDeleteRejectsASubEntityProperty() {
        final List<CqlBuilder> deletes = List.of(PSC.delete("home"), PSC.delete("firstName", " home "), PSC.delete(List.of("firstName", "home")));

        for (final CqlBuilder delete : deletes) {
            final var error = assertThrows(IllegalArgumentException.class, () -> delete.from("t", Person.class));
            assertTrue(error.getMessage().contains("names a sub-entity"), error::getMessage);
        }

        assertEquals("DELETE addr.street, work_addr FROM t WHERE id = ?",
                PSC.delete("home.street", "work").from("t", Person.class).where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE first_name, work_addr FROM t WHERE id = ?", PSC.delete(Person.class).from("t").where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE home FROM t WHERE id = ?", PSC.delete("home").from("t").where(Filters.eq("id", 1)).build().query());
    }

    @Test
    void selectStillExpandsASubEntityProperty() {
        assertEquals("SELECT addr.street AS \"home.street\", addr.city AS \"home.city\" FROM t", PSC.select("home").from("t", Person.class).build().query());
    }

    /** Only the bean property itself is rejected: quoted names, subscripts, function calls and fields of a mapped UDT column are single columns. */
    @Test
    void otherColumnTextIsNotTakenForASubEntity() {
        final Map<String, String> columns = Map.of("\"home\"", "\"home\"", "home['x']", "home['x']", "token(home)", "token(home)", "work.street", "work.street",
                "work_addr", "work_addr", " work ", "work_addr");

        columns.forEach((name, rendered) -> {
            assertEquals("SELECT id AS \"id\" FROM t WHERE " + rendered + " = ?",
                    PSC.select("id").from("t", Person.class).where(Filters.eq(name, 1)).build().query());
            assertEquals("SELECT id AS \"id\" FROM t WHERE (id, " + rendered + ") IN ((?, ?))",
                    PSC.select("id").from("t", Person.class).where(Filters.in(List.of("id", name), List.of(List.of(1, 2)))).build().query());
        });
    }

    @Test
    void renderConditionRejectsASubEntityPropertyAndReleasesItsBuffer() {
        final int before = QueryBuilderLeakAssertions.activeStringBuilderCounter().get();

        assertThrows(IllegalArgumentException.class, () -> PSC.renderCondition(Filters.eq("home", 1), Person.class));
        assertEquals(before, QueryBuilderLeakAssertions.activeStringBuilderCounter().get());
    }
}
