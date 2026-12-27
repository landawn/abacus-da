/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.ACCB;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.LCCB;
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
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.entity.Account;
import com.landawn.abacus.da.entity.Users;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SortDirection;
import com.landawn.abacus.query.condition.GroupBy;
import com.landawn.abacus.query.condition.Limit;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.SK;
import com.landawn.abacus.util.Strings;

public class CqlBuilderSelectTest extends TestBase {

    // ---- DSL dialect matrix: select(...), selectFrom(...), count(...) ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void selectColumnOverloadsRespectDialectNaming(final String name, final CqlBuilder.Dsl dsl, final String firstCol, final String lastCol,
            final String createdCol, final String idWhere) {
        final String single = dsl.select("firstName").from("account").build().query();
        assertTrue(single.startsWith("SELECT " + firstCol), name + ": " + single);
        assertTrue(single.endsWith(" FROM account"), name + ": " + single);

        final String array = dsl.select("firstName", "lastName").from("account").build().query();
        assertTrue(array.contains(firstCol) && array.contains(lastCol), name + ": " + array);

        final String collection = dsl.select(N.asList("firstName", "lastName")).from("account").build().query();
        assertEquals(array, collection, name);

        final String aliased = dsl.select(N.asMap("firstName", "fn")).from("account").build().query();
        assertTrue(aliased.startsWith("SELECT " + firstCol), name + ": " + aliased);
        assertTrue(aliased.contains("\"fn\""), name + ": " + aliased);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void selectClassOverloadsRespectDialectAndExclusions(final String name, final CqlBuilder.Dsl dsl, final String firstCol, final String lastCol,
            final String createdCol, final String idWhere) {
        final String all = dsl.select(Account.class).from("account").build().query();
        assertTrue(all.startsWith("SELECT ") && all.contains(firstCol), name + ": " + all);

        final String noSub = dsl.select(Account.class, false).from("account").build().query();
        assertEquals(all, noSub, name);

        final String excluded = dsl.select(Account.class, N.asSet("firstName")).from("account").build().query();
        assertFalse(excluded.contains(" " + firstCol), name + ": " + excluded);

        final String full = dsl.select(Account.class, false, N.asSet("firstName")).from("account").build().query();
        assertEquals(excluded, full, name);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void selectFromOverloadsRespectDialectAndExclusions(final String name, final CqlBuilder.Dsl dsl, final String firstCol, final String lastCol,
            final String createdCol, final String idWhere) {
        final String fromUsers = dsl.selectFrom(Users.class).build().query();
        assertTrue(fromUsers.startsWith("SELECT ") && fromUsers.contains("FROM simplex.users"), name + ": " + fromUsers);
        assertEquals(fromUsers, dsl.selectFrom(Users.class, (String) null).build().query(), name);
        assertEquals(fromUsers, dsl.selectFrom(Users.class, null, false).build().query(), name);

        final String usersExcluded = dsl.selectFrom(Users.class, null, N.asSet("createdTime")).build().query();
        assertTrue(usersExcluded.contains("FROM simplex.users"), name + ": " + usersExcluded);
        assertFalse(usersExcluded.contains(createdCol), name + ": " + usersExcluded);
        assertEquals(usersExcluded, dsl.selectFrom(Users.class, null, false, N.asSet("createdTime")).build().query(), name);

        final String accountNoSub = dsl.selectFrom(Account.class, false).build().query();
        assertTrue(accountNoSub.startsWith("SELECT ") && accountNoSub.contains(firstCol), name + ": " + accountNoSub);

        final String accountExcluded = dsl.selectFrom(Account.class, N.asSet("firstName")).build().query();
        assertFalse(accountExcluded.contains(" " + firstCol), name + ": " + accountExcluded);
        assertEquals(accountExcluded, dsl.selectFrom(Account.class, false, N.asSet("firstName")).build().query(), name);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void countOverloadsRenderCountAllAcrossDialects(final String name, final CqlBuilder.Dsl dsl, final String firstCol, final String lastCol,
            final String createdCol, final String idWhere) {
        assertEquals("SELECT count(*) FROM simplex.users", dsl.count(Users.class).build().query(), name);
        assertEquals("SELECT count(*) FROM account WHERE " + idWhere, dsl.count("account").where(Filters.eq("id", 1)).build().query(), name);
    }

    // ---- SELECT projections, expressions, FROM & table references ----

    @Test
    public void selectExactAliasesFunctionsAndExpressions() {
        assertEquals("SELECT id, name, email FROM users WHERE status = ?",
                PSC.select("id", "name", "email").from("users").where(Filters.eq("status", "active")).build().query());
        assertEquals("SELECT first_name AS \"firstName\", last_name AS \"lastName\" FROM account",
                PSC.select("firstName", "lastName").from("account").build().query());
        assertEquals("SELECT first_name AS \"firstName\", last_name AS \"lastName\" FROM account",
                NSC.select(Arrays.asList("firstName", "lastName")).from("account").build().query());
        assertEquals("SELECT firstName, lastName FROM account", PSB.select("firstName", "lastName").from("account").build().query());
        assertEquals("SELECT firstName, lastName FROM account", NSB.select("firstName", "lastName").from("account").build().query());

        final Map<String, String> columnAliases = new LinkedHashMap<>();
        columnAliases.put("firstName", "fname");
        columnAliases.put("lastName", "lname");
        columnAliases.put("emailAddress", "email");
        assertEquals("SELECT first_name AS \"fname\", last_name AS \"lname\", email_address AS \"email\" FROM account",
                PSC.select(columnAliases).from("account").build().query());

        assertEquals("SELECT COUNT(*) FROM account WHERE status = ?",
                PSC.select("COUNT(*)").from("account").where(Filters.eq("status", "active")).build().query());
        assertEquals("SELECT WRITETIME(last_update_time) AS lastUpdatedAt FROM account",
                PSC.select("WRITETIME(lastUpdateTime) AS lastUpdatedAt").from("account").build().query());
        assertEquals("SELECT id, name FROM app.users", PSC.select("id", "name").from("app.users").build().query());
        assertEquals("SELECT value FROM items", PSC.select("value").from("items", (Class<?>) null).build().query());
        assertEquals("SELECT id FROM users", PSC.select("id").from("users").build().query());
        assertEquals("SELECT id FROM ks.users", PSC.select("id").from("ks.users").build().query());
        assertEquals("SELECT value FROM \"key\"\"space\".\"table\"\"name\"", PSC.select("value").from("\"key\"\"space\".\"table\"\"name\"").build().query());
        assertEquals("SELECT a FROM t WHERE a = 1 ALLOW FILTERING", PSC.select("a").from("t").where("a = 1").append("ALLOW FILTERING").build().query());

        final String[] selectColumns = { "id", "firstName" };
        final CqlBuilder select = PSC.select(selectColumns);
        selectColumns[1] = "email";
        assertEquals("SELECT id, first_name AS \"firstName\" FROM account", select.from("account").build().query());
    }

    @Test
    public void fromRejectsRepeatedCallAndAllExcludedSelect() {
        final CqlBuilder selectBuilder = PSC.select("firstName").from("account");
        assertThrows(IllegalStateException.class, () -> selectBuilder.from("account2"));

        final String message = "No selectable property remains after exclusions for: " + SingleFieldNote.class.getName();
        final Set<String> all = Set.of("body");
        assertAll(() -> assertEquals(message, assertThrows(IllegalArgumentException.class, () -> PSC.select(SingleFieldNote.class, all)).getMessage()),
                () -> assertEquals(message, assertThrows(IllegalArgumentException.class, () -> PSC.select(SingleFieldNote.class, true, all)).getMessage()),
                () -> assertEquals(message, assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(SingleFieldNote.class, all)).getMessage()),
                () -> assertEquals(message, assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(SingleFieldNote.class, true, all)).getMessage()),
                () -> assertEquals("SELECT body AS \"body\" FROM single_field_note", PSC.selectFrom(SingleFieldNote.class, Set.of("x")).build().query()));
    }

    @Test
    public void columnExpressionsKeepLiteralsAndConvertLaterNames() {
        final String expression = "myFunc(['a]'], 'FooBar\\', lastName)";
        final String rendered = "myFunc(['a]'], 'FooBar\\', last_name)";

        assertAll(() -> assertEquals("SELECT " + rendered + " AS \"" + expression + "\" FROM t", PSC.select(expression).from("t").build().query()),
                () -> assertEquals("SELECT a FROM t ORDER BY " + rendered, PSC.select("a").from("t").orderBy(expression).build().query()),
                () -> assertEquals("SELECT a FROM t ORDER BY " + rendered + " DESC",
                        PSC.select("a").from("t").orderBy(expression, SortDirection.DESC).build().query()),
                () -> assertEquals("SELECT a FROM t GROUP BY " + rendered, PSC.select("a").from("t").groupBy(expression).build().query()),
                () -> assertEquals("SELECT a FROM t WHERE " + rendered + " = ?", PSC.select("a").from("t").where(Filters.eq(expression, 1)).build().query()),
                () -> assertEquals("DELETE m[$$Foo]Bar$$] FROM t", PSC.delete("m[$$Foo]Bar$$]").from("t").build().query()),
                () -> assertEquals("SELECT myFunc($$it's$$, first_name) AS \"x\" FROM t",
                        PSC.select(Map.of("myFunc($$it's$$, firstName)", "x")).from("t").build().query()),
                () -> assertEquals("SELECT m[$$Foo -- Bar$$] FROM t", PSC.select("m[$$Foo -- Bar$$]").from("t").build().query()));

        for (final String rejected : List.of("f(['a]'] # c)", "m[$$a]$$ # c]", "f('C:\\' # c)", "f(['a]'] -- c)", "m[$$a]$$ // c]", "f($$a$$ /* c */)")) {
            assertThrows(IllegalArgumentException.class, () -> PSC.select(rejected).from("t"), rejected);
            assertThrows(IllegalArgumentException.class, () -> PSC.delete(rejected).from("t"), rejected);
        }
    }

    @Test
    public void inlineAliasIsKeptBesideALiteralWithABracketInsideAList() {
        assertAll(() -> assertEquals("SELECT f(['a]'], first_name) AS fooBar FROM t", PSC.select("f(['a]'], firstName) AS fooBar").from("t").build().query()),
                () -> assertEquals("SELECT id, ['a]'] AS fooBar FROM t", PSC.select(List.of("id", "['a]'] AS fooBar")).from("t").build().query()),
                () -> assertEquals("SELECT [firstName, 'a]'] AS foo FROM t", PAC.select("[firstName, 'a]'] AS foo").from("t").build().query()),
                () -> assertEquals("SELECT f(['a]'], first_name) AS \"fooBar\" FROM t",
                        PSC.select("f(['a]'], firstName) as \"fooBar\"").from("t").build().query()),
                () -> assertEquals("SELECT first_name, ['a]'] AS foo, lastName AS lN FROM t",
                        PSC.select("firstName, ['a]'] AS foo, lastName AS lN").from("t").build().query()),
                () -> assertEquals("SELECT CAST(first_name AS text), ['a]'] AS foo FROM t",
                        PSC.select("CAST(firstName AS text), ['a]'] AS foo").from("t").build().query()),
                // The parent loses the alias after a literal with a backslash too, also without a list.
                () -> assertEquals("SELECT f('C:\\', '#tag') AS fooBar FROM t", PSC.select("f('C:\\', '#tag') AS fooBar").from("t").build().query()),
                () -> assertEquals("SELECT 'C:\\' AS fooBar FROM t", PSC.select("'C:\\' AS fooBar").from("t").build().query()));

        // A column or marker named "as" after an operator is no alias.
        assertAll(() -> assertEquals("SELECT ['a]'] + as FROM t", PSC.select("['a]'] + as").from("t").build().query()),
                () -> assertEquals("SELECT ['a]'] + :as FROM t", PSC.select("['a]'] + :as").from("t").build().query()),
                () -> assertEquals("SELECT f(['a]']) + as AS foo FROM t", PSC.select("f(['a]']) + as AS foo").from("t").build().query()));

        // Without a top-level AS the item still gets its own text as the label, and a second alias is rejected as for any other item.
        assertAll(
                () -> assertEquals("SELECT f(['a]'], CAST(first_name AS text)) AS \"f(['a]'], CAST(firstName AS text))\" FROM t",
                        PSC.select("f(['a]'], CAST(firstName AS text))").from("t").build().query()),
                () -> assertEquals("SELECT ['a]'] AS \"foo\" FROM t", PSC.select(Map.of("['a]']", "foo")).from("t").build().query()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select(Map.of("['a]'] AS fooBar", "foo")).from("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select(Map.of("f('C:\\', '#tag') AS fooBar", "foo")).from("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("['a]'] AS").from("t")));
    }

    @Test
    public void reservedKeywordAliasesAndGroupByDirectionScannerCoverEdgeTokens() {
        // isSingleAliasSuffix (L4488, L4495, L4501-4502): unquoted alias with space/comma/paren & rejected quote aliases
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.select("desc AS \"a\" extra").from("t")),
                () -> assertEquals("SELECT desc AS a b FROM t", PSC.select("desc AS a b").from("t").build().query()),
                () -> assertEquals("SELECT desc AS a,b FROM t", PSC.select("desc AS a,b").from("t").build().query()),
                () -> assertEquals("SELECT desc AS a(b) FROM t", PSC.select("desc AS a(b)").from("t").build().query()),
                () -> assertEquals("SELECT desc AS a)b FROM t", PSC.select("desc AS a)b").from("t").build().query()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("desc AS a\"b").from("t")),
                () -> assertEquals("SELECT \"desc\" AS alias1 FROM t", PSC.select("desc AS alias1").from("t").build().query()),
                // hasSortDirection (L4146-4200): comments, quotes, dollar strings, nested parens, non-ASC/DESC 3/4-char tokens
                () -> assertEquals("SELECT id FROM t GROUP BY a, b, 'x', \"y\", $$z$$, fn('x', \"y\", $$z$$, (1)), a.desc, foo, bars",
                        PSC.select("id")
                                .from("t")
                                .append(new GroupBy(Filters.expr("a -- c1\n, b // c2\n, 'x', \"y\", $$z$$, fn('x', \"y\", $$z$$, (1)), a.desc, foo, bars")))
                                .build()
                                .query()
                                .replaceAll("\\s+", " ")
                                .replace(" ,", ",")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").append(new GroupBy(Filters.expr("a ASC")))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").append(new GroupBy(Filters.expr("a DESC")))),
                // Unresolved Limit with OFFSET / comma / FETCH (L4089)
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").append(new Limit("2147483648 OFFSET 1"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").append(new Limit("1, 2147483648"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("t").append(new Limit("FETCH FIRST 2147483648 ROWS ONLY"))),
                // L4200: lone ASC / DESC as first item token (hasItemToken == false)
                () -> assertTrue(PSC.select("id").from("t").append(new GroupBy(Filters.expr("asc, desc"))).build().query().contains("GROUP BY")),
                // L507: non-bean empty record in setEntityClass
                () -> assertEquals("SELECT id FROM empty_record", PSC.select("id").from("empty_record", EmptyRecord.class).build().query()),
                // L2956, L2959, L2972, L2984, L2988: non-identifier / hyphenated / invalid-comment mapped columns
                () -> assertTrue(PSC.selectFrom(WeirdMappedColumns.class).build().query().contains("FROM")),
                // L3047: shadowed column with explicit propAlias and rejected table alias
                () -> assertTrue(PSC.select(Map.of("upc", "u")).from(ShadowedSelectBean.class).build().query().contains("AS \"u\"")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(ShadowedSelectBean.class, "s")),
                // L4533/4559/4584: deleteFrom with no columns
                () -> assertEquals("DELETE FROM t WHERE id = ?", PSC.deleteFrom("t").where(Filters.eq("id", 1)).build().query()));
    }

    public record EmptyRecord() {
    }

    public record WeirdMappedColumns(@Column("123col") String numStart, @Column("a-b") String hyphen, @Column("a") String oneChar) {
    }

    public record ShadowedSelectBean(@Column("\"upc\"") String a, String upc) {
    }

    // ---- selectModifier(...) & distinct() ----

    @Test
    public void distinctAndSelectModifierRenderBeforeAndAfterFrom() {
        assertAll(() -> assertEquals("SELECT DISTINCT name FROM account", PSC.select("name").from("account").distinct().build().query()),
                () -> assertEquals("SELECT DISTINCT name FROM account", PSC.select("name").distinct().from("account").build().query()),
                () -> assertEquals("SELECT json a FROM t", PSC.select("a").selectModifier("JSON").from("t").build().query()),
                () -> assertEquals("SELECT JSON a FROM t", PSC.select("a").from("t").selectModifier("JSON").build().query()),
                () -> assertEquals("SELECT DISTINCT a FROM t", PSC.select("a").selectModifier("DISTINCT /* c */").from("t").build().query().replace("  ", " ")),
                () -> assertEquals("SELECT DISTINCT /* c */ a FROM t", PSC.select("a").from("t").selectModifier("DISTINCT /* c */").build().query()),
                () -> assertEquals("SELECT DISTINCT a FROM t WHERE a = ?",
                        PSC.select("a").from("t").selectModifier("DISTINCT").where(Filters.eq("a", 1)).build().query()),
                () -> assertEquals("SELECT DISTINCT a FROM t WHERE a = ?",
                        PSC.select("a").selectModifier("DISTINCT").from("t").where(Filters.eq("a", 1)).build().query()),
                () -> assertEquals("SELECT DISTINCT ';' a FROM t", PSC.select("a").from("t").selectModifier("DISTINCT ';'").build().query()),
                () -> assertEquals("SELECT DISTINCT $$;$$ a FROM t", PSC.select("a").from("t").selectModifier("DISTINCT $$;$$").build().query()),
                () -> assertEquals("SELECT DISTINCT -- c\n a FROM t WHERE a = ?",
                        PSC.select("a").from("t").selectModifier("DISTINCT -- c").where(Filters.eq("a", 1)).build().query()),
                () -> assertEquals("SELECT DISTINCT // c\n a FROM t WHERE a = ?",
                        PSC.select("a").from("t").where(Filters.eq("a", 1)).selectModifier("DISTINCT // c").build().query()),
                () -> assertEquals("SELECT a FROM t", PSC.select("a").from("t").selectModifier(null).build().query()),
                () -> assertEquals("SELECT a FROM t", PSC.select("a").from("t").selectModifier("").build().query()));
    }

    @Test
    public void selectModifierRejectsUnsafeExpressionsBeforeAndAfterFrom() {
        for (final String modifier : List.of("DISTINCT;", "DISTINCT ;x", "DISTINCT 'x", "DISTINCT \"x", "DISTINCT $$x", "DISTINCT /* c", "-- c", "/* c */")) {
            assertThrows(IllegalArgumentException.class, () -> PSC.select("a").selectModifier(modifier).from("t"), "before: " + modifier);
            assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").selectModifier(modifier), "after: " + modifier);
            assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(Filters.eq("a", 1)).selectModifier(modifier),
                    "after where: " + modifier);
        }

        final CqlBuilder builder = PSC.select("a").from("t");
        assertThrows(IllegalArgumentException.class, () -> builder.selectModifier("DISTINCT;"));
        assertEquals("SELECT DISTINCT a FROM t", builder.selectModifier("DISTINCT").build().query());

        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").selectModifier(" "));
        assertThrows(IllegalStateException.class, () -> PSC.update("t").set("a").selectModifier("DISTINCT;"));
        assertThrows(IllegalStateException.class, () -> PSC.select("a").from("t").selectModifier("DISTINCT").selectModifier("JSON;"));
    }

    // ---- ORDER BY, GROUP BY, LIMIT, ALLOW FILTERING & COUNT ----

    @Test
    public void orderByGroupByAndLimitOverloadsRenderExpectedCql() {
        assertEquals("SELECT id FROM items ORDER BY first_name DESC, last_name DESC",
                PSC.select("id").from("items").orderBy(List.of("firstName", "lastName"), SortDirection.DESC).build().query());
        assertEquals("SELECT id FROM items ORDER BY first_name ASC",
                PSC.select("id").from("items").orderBy(Map.of("firstName", SortDirection.ASC)).build().query());
        assertEquals("SELECT first_name AS \"firstName\", last_name AS \"lastName\" FROM account WHERE id = :id LIMIT 9",
                NSC.select("firstName", "lastName").from("account").where(Filters.eq("id", Filters.QME)).limit(9).build().query());
        assertEquals("SELECT value FROM items GROUP BY a = ?", PSC.select("value").from("items").append(new GroupBy(Filters.eq("a", 1))).build().query());
        assertEquals("SELECT value FROM items LIMIT 5", PSC.select("value").from("items").append(new Limit(5)).build().query());
        assertEquals("SELECT value FROM items LIMIT 2147483648", PSC.select("value").from("items").append(new Limit("2147483648")).build().query());
    }

    @Test
    public void allowFilteringIsRenderedLastRegardlessOfCallOrder() {
        final String expected = "SELECT id FROM account WHERE first_name = ? ORDER BY id ASC LIMIT 5 ALLOW FILTERING";

        final SP afFirst = PSC.select("id").from("account").allowFiltering().where(Filters.eq("firstName", "x")).orderByAsc("id").limit(5).build();
        assertEquals(expected, afFirst.query());
        assertEquals(N.asList("x"), afFirst.parameters());
        assertEquals(1, Strings.countMatches(afFirst.query(), "ALLOW FILTERING"));

        assertEquals(expected, PSC.select("id").from("account").where(Filters.eq("firstName", "x")).allowFiltering().orderByAsc("id").limit(5).build().query());
        assertEquals(expected, PSC.select("id").from("account").where(Filters.eq("firstName", "x")).orderByAsc("id").limit(5).allowFiltering().build().query());

        assertEquals("SELECT id FROM account WHERE id = ? ALLOW FILTERING",
                PSC.select("id").from("account").allowFiltering().appendIf(true, Filters.eq("id", 1)).build().query());
        assertEquals("SELECT id FROM account WHERE id = :id ALLOW FILTERING",
                NSC.select("id").from("account").allowFiltering().append(Filters.eq("id", 1)).build().query());

        final String bare = PSC.select("id").from("account").allowFiltering().build().query();
        assertEquals("SELECT id FROM account ALLOW FILTERING", bare);
        assertEquals(bare, PSC.select("id").from("account").allowFiltering().apply(SP::query));
        assertEquals("SELECT * FROM events WHERE type = ? AND timestamp >= ? ALLOW FILTERING",
                PSC.select("*")
                        .from("events")
                        .where(Filters.and(Filters.eq("type", "login"), Filters.ge("timestamp", new Date())))
                        .allowFiltering()
                        .build()
                        .query());
    }

    @Test
    public void rejectedIncompleteJoinDoesNotEmitAllowFilteringPrematurely() {
        final CqlBuilder joinBuilder = PSC.select("a").from("t").join("u").allowFiltering();
        assertThrows(IllegalStateException.class, joinBuilder::build);
        assertEquals("SELECT a FROM t JOIN u ON t.id = u.id ALLOW FILTERING", joinBuilder.on("t.id = u.id").build().query());

        final CqlBuilder leftJoinBuilder = PSC.select("a").from("t").allowFiltering().leftJoin("u");
        assertThrows(IllegalStateException.class, leftJoinBuilder::build);
        assertThrows(IllegalStateException.class, leftJoinBuilder::build);
        assertEquals("SELECT a FROM t LEFT JOIN u ON x = y WHERE b = ? ALLOW FILTERING", leftJoinBuilder.on("x = y").where(Filters.eq("b", 1)).build().query());
    }

    @Test
    public void countQueryDoesNotCarryImplicitLimit() {
        final String countCql = NSC.select(N.asList(SK.COUNT_ALL)).from("account").appendIf(true, Filters.eq("id", Filters.QME)).build().query();
        assertEquals("SELECT count(*) FROM account WHERE id = :id", countCql);
        assertFalse(countCql.toUpperCase().contains("LIMIT"), countCql);

        final String explicitLimit = NSC.select(N.asList(SK.COUNT_ALL)).from("account").appendIf(true, Filters.eq("id", Filters.QME)).limit(1).build().query();
        assertTrue(explicitLimit.endsWith("LIMIT 1"), explicitLimit);
    }

    // ---- Reserved keyword quoting & memoization in SELECT ----

    @Test
    public void selectFromQuotesReservedKeywordColumnsAcrossNamingPoliciesAndMemoizesPerPolicy() {
        final String expected = "SELECT id AS \"id\", \"desc\" AS \"desc\", \"order\" AS \"order\", user_name AS \"userName\" FROM keyword_entity WHERE id = ?";

        for (int i = 0; i < 3; i++) {
            assertEquals(expected, PSC.selectFrom(KeywordEntity.class).where(Filters.eq("id", 1)).build().query());
        }
        assertEquals(expected, PSC.select(KeywordEntity.class).from(KeywordEntity.class).where(Filters.eq("id", 1)).build().query());

        assertEquals("SELECT ID AS \"id\", \"desc\" AS \"desc\", \"order\" AS \"order\", USER_NAME AS \"userName\" FROM KEYWORD_ENTITY",
                PAC.selectFrom(KeywordEntity.class).build().query());
        assertEquals("SELECT id AS \"id\", \"desc\" AS \"desc\", \"order\" AS \"order\", userName AS \"userName\" FROM keywordEntity",
                PLC.selectFrom(KeywordEntity.class).build().query());
        assertEquals("SELECT id, \"desc\", \"order\", userName FROM KeywordEntity", PSB.selectFrom(KeywordEntity.class).build().query());
        assertEquals("SELECT id AS \"id\", \"desc\" AS \"desc\", \"order\" AS \"order\", user_name AS \"userName\" FROM keyword_entity WHERE id = :id",
                NSC.selectFrom(KeywordEntity.class).where(Filters.eq("id", 1)).build().query());

        for (int i = 0; i < 2; i++) {
            assertEquals("SELECT id AS \"id\", user_name AS \"userName\", note2 AS \"note2\" FROM plain_entity",
                    PSC.selectFrom(PlainEntity.class).build().query());
        }
        assertEquals("SELECT id AS \"id\", \"desc\" AS \"desc\", \"order\" AS \"order\", user_name AS \"userName\" FROM keyword_entity",
                PSC.selectFrom(KeywordEntity.class).build().query());
        assertEquals("SELECT id AS \"id\", user_name AS \"userName\", note2 AS \"note2\" FROM plain_entity", PSC.selectFrom(PlainEntity.class).build().query());

        final String snake = "SELECT id AS \"id\", in_to AS \"inTo\" FROM policy_keyword_entity_a";
        final String camel = "SELECT id AS \"id\", \"into\" AS \"inTo\" FROM policyKeywordEntityA";
        assertEquals(snake, PSC.selectFrom(PolicyKeywordEntityA.class).build().query());
        assertEquals(camel, PLC.selectFrom(PolicyKeywordEntityA.class).build().query());
        assertEquals(snake, PSC.selectFrom(PolicyKeywordEntityA.class).build().query());
        assertEquals(camel.replace("EntityA", "EntityB"), PLC.selectFrom(PolicyKeywordEntityB.class).build().query());
        assertEquals(snake.replace("entity_a", "entity_b"), PSC.selectFrom(PolicyKeywordEntityB.class).build().query());
        assertEquals(camel.replace("EntityA", "EntityB"), PLC.selectFrom(PolicyKeywordEntityB.class).build().query());

        final String mapped = "SELECT id AS \"id\", \"order\" AS \"orderNo\", user_name AS \"userName\" FROM mapped_row WHERE id = ?";
        for (int i = 0; i < 2; i++) {
            assertEquals(mapped, PSC.selectFrom(MappedRow.class).where(Filters.eq("id", 1)).build().query());
        }
    }

    @Test
    public void selectQuotesReservedDottedChainsAliasesAndQualifiedTableReferences() {
        assertEquals("SELECT id AS \"id\", \"desc\" AS \"description\", addr.\"order\" AS \"address\", \"Addr\".\"desc\" AS \"extra\" "
                + "FROM reserved_columns_entity", PSC.selectFrom(ReservedColumnsEntity.class).build().query());
        assertEquals("SELECT \"order\".\"add\".\"desc\" AS \"order.add.desc\" FROM t", PSC.select("order.add.desc").from("t").build().query());
        assertEquals("SELECT \"desc\" AS \"d\" FROM items", PSC.select(Collections.singletonMap("desc", "d")).from("items").build().query());
        assertEquals("SELECT \"desc\" AS \"a b\" FROM items", PSC.select(Collections.singletonMap("desc", "a b")).from("items").build().query());
        assertEquals("SELECT \"desc\" AS \"a,b\" FROM items", PSC.select(Collections.singletonMap("desc", "a,b")).from("items").build().query());
        assertEquals("SELECT value FROM \"order\".\"order\"", PSC.select("value").from("order.order").build().query());
        assertEquals("SELECT value FROM \"order\"", PSC.select("value").from("\"order\"").build().query());
        assertEquals("SELECT \"desc\", \"order\", \"limit\", desc2, order_no, \"from\" FROM t",
                PSB.select("DESC", "Order", "lImIt", "desc2", "order_no", "from").from("t").build().query());
    }

    // ---- Sub-entity SELECT and custom exclusion sets ----

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void selectWithSubEntityPropertiesHonorsCustomExclusionSetsAndSelectFromRejectsSubEntities() {
        final TreeSet<String> firstNameAnyCase = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        firstNameAnyCase.add("FIRSTNAME");

        final TreeSet<String> homeAnyCase = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        homeAnyCase.add("HOME");

        final TreeSet<Object> integers = new TreeSet<>();
        integers.add(1);
        final Set<String> wronglyTyped = (Set) integers;

        final String all = "SELECT id AS \"id\", first_name AS \"firstName\", sub_entity_addr.street AS \"home.street\", sub_entity_addr.city AS \"home.city\" FROM p";

        assertAll(() -> assertEquals("SELECT id AS \"id\" FROM p", PSC.select(SubEntityPerson.class, false, firstNameAnyCase).from("p").build().query()),
                () -> assertEquals("SELECT id AS \"id\", sub_entity_addr.street AS \"home.street\", sub_entity_addr.city AS \"home.city\" FROM p",
                        PSC.select(SubEntityPerson.class, true, firstNameAnyCase).from("p").build().query()),
                () -> assertEquals("SELECT id AS \"id\", first_name AS \"firstName\" FROM p",
                        PSC.select(SubEntityPerson.class, true, homeAnyCase).from("p").build().query()),
                () -> assertEquals("SELECT id AS \"id\", first_name AS \"firstName\" FROM p",
                        PSC.select(SubEntityPerson.class, true, Set.of("home")).from("p").build().query()),
                () -> assertEquals("SELECT id AS \"id\", first_name AS \"firstName\", sub_entity_addr.street AS \"home.street\" FROM p",
                        PSC.select(SubEntityPerson.class, true, new HashSet<>(List.of("home.city", "home.str", "home."))).from("p").build().query()),
                () -> assertEquals(all, PSC.select(SubEntityPerson.class, true, Set.of("x", "y")).from("p").build().query()),
                () -> assertEquals(all, PSC.select(SubEntityPerson.class, true, wronglyTyped).from("p").build().query()),
                () -> assertEquals("SELECT id AS \"id\", first_name AS \"firstName\" FROM p",
                        PSC.select(SubEntityPerson.class, false, wronglyTyped).from("p").build().query()));

        final IllegalArgumentException subEntityError = assertThrows(IllegalArgumentException.class,
                () -> PSC.selectFrom(SubEntityPerson.class, null, true, null));
        assertEquals("Cassandra CQL does not support the multi-table FROM clause required by nested entity properties", subEntityError.getMessage());

        final String withoutHome = "SELECT id AS \"id\", first_name AS \"firstName\" FROM sub_entity_person";
        assertAll(() -> assertEquals(withoutHome, PSC.selectFrom(SubEntityPerson.class, true, Set.of("home")).build().query()),
                () -> assertEquals(withoutHome, PSC.selectFrom(SubEntityPerson.class, true, Set.of("home.street", "home.city")).build().query()),
                () -> assertEquals(withoutHome, PSC.selectFrom(SubEntityPerson.class, null, true, homeAnyCase).build().query()),
                () -> assertEquals(subEntityError.getMessage(),
                        assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(SubEntityPerson.class, true, Set.of("home.city"))).getMessage()));
    }

    @Test
    public void selectFromLeavesOutASubEntityOfTheClassItselfAsSelectDoes() {
        final String expected = "SELECT id AS \"id\", first_name AS \"firstName\" FROM tree_node";
        assertEquals(expected, PSC.select(TreeNode.class, true).from("tree_node").build().query());
        assertEquals(expected, PSC.selectFrom(TreeNode.class, true).build().query());
        assertEquals("SELECT id AS \"id\" FROM tree_node", PSC.selectFrom(TreeNode.class, true, Set.of("firstName")).build().query());
    }

    // ---- Helpers & fixtures ----

    public static class TreeNode {
        public int id;
        public String firstName;
        public TreeNode parent;
        public List<TreeNode> children;
    }

    static Stream<Arguments> allDsls() {
        return Stream.of(Arguments.of("NSB", NSB, "firstName", "lastName", "createdTime", "id = :id"),
                Arguments.of("NSC", NSC, "first_name", "last_name", "created_time", "id = :id"),
                Arguments.of("NAC", NAC, "FIRST_NAME", "LAST_NAME", "CREATED_TIME", "ID = :id"),
                Arguments.of("NLC", NLC, "firstName", "lastName", "createdTime", "id = :id"),
                Arguments.of("PSB", PSB, "firstName", "lastName", "createdTime", "id = ?"),
                Arguments.of("PSC", PSC, "first_name", "last_name", "created_time", "id = ?"),
                Arguments.of("PAC", PAC, "FIRST_NAME", "LAST_NAME", "CREATED_TIME", "ID = ?"),
                Arguments.of("PLC", PLC, "firstName", "lastName", "createdTime", "id = ?"),
                Arguments.of("SCCB", SCCB, "first_name", "last_name", "created_time", "id = 1"),
                Arguments.of("ACCB", ACCB, "FIRST_NAME", "LAST_NAME", "CREATED_TIME", "ID = 1"),
                Arguments.of("LCCB", LCCB, "firstName", "lastName", "createdTime", "id = 1"));
    }

    public static class SingleFieldNote {
        private String body;

        public String getBody() {
            return body;
        }

        public void setBody(final String body) {
            this.body = body;
        }
    }

    public static class KeywordEntity {
        @Id
        private long id;
        private String desc;
        private String order;
        private String userName;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getDesc() {
            return desc;
        }

        public void setDesc(final String desc) {
            this.desc = desc;
        }

        public String getOrder() {
            return order;
        }

        public void setOrder(final String order) {
            this.order = order;
        }

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }
    }

    public static class PolicyKeywordEntityA {
        @Id
        private long id;
        private String inTo;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getInTo() {
            return inTo;
        }

        public void setInTo(final String inTo) {
            this.inTo = inTo;
        }
    }

    public static class PolicyKeywordEntityB extends PolicyKeywordEntityA {
    }

    public static class PlainEntity {
        @Id
        private long id;
        private String userName;
        private String note2;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }

        public String getNote2() {
            return note2;
        }

        public void setNote2(final String note2) {
            this.note2 = note2;
        }
    }

    public static class MappedRow {
        @Id
        private long id;
        @Column("order")
        private String orderNo;
        private String userName;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getOrderNo() {
            return orderNo;
        }

        public void setOrderNo(final String orderNo) {
            this.orderNo = orderNo;
        }

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }
    }

    @Table("reserved_columns_entity")
    public static class ReservedColumnsEntity {
        @Id
        private long id;
        @Column("desc")
        private String description;
        @Column("addr.order")
        private String address;
        @Column("\"Addr\".desc")
        private String extra;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getDescription() {
            return description;
        }

        public void setDescription(final String description) {
            this.description = description;
        }

        public String getAddress() {
            return address;
        }

        public void setAddress(final String address) {
            this.address = address;
        }

        public String getExtra() {
            return extra;
        }

        public void setExtra(final String extra) {
            this.extra = extra;
        }
    }

    public static class SubEntityAddr {
        private String street;
        private String city;

        public String getStreet() {
            return street;
        }

        public void setStreet(final String street) {
            this.street = street;
        }

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    public static class SubEntityPerson {
        @Id
        private long id;
        private String firstName;
        private SubEntityAddr home;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public SubEntityAddr getHome() {
            return home;
        }

        public void setHome(final SubEntityAddr home) {
            this.home = home;
        }
    }
}
