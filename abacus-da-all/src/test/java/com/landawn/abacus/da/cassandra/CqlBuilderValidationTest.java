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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.time.LocalDate;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.entity.Account;
import com.landawn.abacus.da.entity.Users;
import com.landawn.abacus.query.AbstractQueryBuilder;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.N;

public class CqlBuilderValidationTest extends TestBase {

    // ---- Factory argument validation & leak safety ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void factoryMethodsRejectNullAndEmptyArgumentsSymmetrically(final String name, final CqlBuilder.Dsl dsl) {
        assertAll(name, () -> assertThrows(IllegalArgumentException.class, () -> dsl.insert((String) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> dsl.insert("")),
                () -> assertThrows(IllegalArgumentException.class, () -> dsl.update((String) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> dsl.deleteFrom((String) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> dsl.select((String) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> dsl.count((String) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> dsl.count((Class<?>) null)),
                () -> assertThrows(IllegalArgumentException.class, () -> dsl.renderCondition(null, Account.class)));
    }

    @Test
    public void renderConditionAcceptsNullEntityClassAndRejectsNullCondition() {
        final String cql = PSC.renderCondition(Filters.eq("firstName", "John"), null).build().query();
        assertTrue(cql.contains("first_name") && cql.contains("?"), cql);
        assertEquals("firstName = :firstName", NSB.renderCondition(Filters.eq("firstName", "John"), null).build().query().trim());
        assertThrows(IllegalArgumentException.class, () -> PSC.renderCondition(null, null));
    }

    @Test
    public void failedDslFactoriesReleasePooledBuffers() throws Exception {
        final AtomicInteger counter = QueryBuilderLeakAssertions.activeStringBuilderCounter();
        final int before = counter.get();

        assertThrows(IllegalArgumentException.class, () -> PSC.insert(Integer.valueOf(3)));
        assertThrows(IllegalArgumentException.class, () -> PSC.insert(Integer.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(Integer.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(N.asList(N.asMap("a", 1), N.asMap("b", 2))));
        assertThrows(IllegalArgumentException.class, () -> PSC.update(Integer.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.delete(Integer.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.deleteFrom(Integer.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.select(Integer.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(Integer.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.count(Integer.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.renderCondition(Filters.or(Filters.eq("a", 1), Filters.eq("b", 2)), Account.class));

        assertThrows(UnsupportedOperationException.class, () -> PSC.update("t", LongDateFormatEntity.class));
        assertThrows(UnsupportedOperationException.class, () -> PSC.deleteFrom("t", LongDateFormatEntity.class));
        assertThrows(UnsupportedOperationException.class, () -> NSC.update(LongDateFormatEntity.class));
        assertThrows(UnsupportedOperationException.class, () -> NSC.insert(new LongDateFormatEntity()));
        assertThrows(UnsupportedOperationException.class, () -> PSC.renderCondition(Filters.eq("id", 1), LongDateFormatEntity.class));

        assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(BadTableEntity.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(BadTableEntity.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.count(BadTableEntity.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.update(BadTableEntity.class));
        assertThrows(IllegalArgumentException.class, () -> PSC.update(BadTableEntity.class, null));
        assertThrows(IllegalArgumentException.class, () -> PSC.deleteFrom(BadTableEntity.class));
        assertThrows(IllegalArgumentException.class, () -> NSC.update(BadTableEntity.class));
        assertThrows(IllegalArgumentException.class, () -> NSC.deleteFrom(BadTableEntity.class));

        assertEquals(before, counter.get());

        final CqlBuilder builder = PSC.selectFrom(Account.class);
        assertEquals(before + 1, counter.get());
        builder.build();
        assertEquals(before, counter.get());
    }

    // ---- Builder lifecycle & state validation ----

    @Test
    public void closedBuilderRejectsSubsequentCallsWithIllegalStateException() {
        final CqlBuilder ttlBuilder = PSC.select("firstName").from("account");
        ttlBuilder.build();
        assertThrows(IllegalStateException.class, () -> ttlBuilder.usingTTL(1));

        final CqlBuilder ifExistsBuilder = PSC.select("firstName").from("account");
        ifExistsBuilder.build();
        assertThrows(IllegalStateException.class, ifExistsBuilder::ifExists);

        final CqlBuilder allowFilteringBuilder = PSC.select("firstName").from("account");
        allowFilteringBuilder.build();
        assertThrows(IllegalStateException.class, allowFilteringBuilder::allowFiltering);

        final CqlBuilder batchBuilder = PSC.batchInsert(N.asList(N.asMap("id", 1), N.asMap("id", 2))).into("account");
        batchBuilder.build();
        assertThrows(IllegalStateException.class, () -> batchBuilder.into("account2"));
    }

    @Test
    public void insertSelectIsRejectedByEveryIntoOverloadWithoutMutatingSelect() {
        final CqlBuilder byName = PSC.select("id");
        assertThrows(IllegalStateException.class, () -> byName.into("archived_items"));
        assertEquals("SELECT id FROM items", byName.from("items").build().query());

        final CqlBuilder byClass = PSC.select("id");
        assertThrows(IllegalStateException.class, () -> byClass.into(Account.class));
        assertEquals("SELECT id FROM items", byClass.from("items").build().query());

        final CqlBuilder byNameAndClass = PSC.select("id");
        assertThrows(IllegalStateException.class, () -> byNameAndClass.into("archived_items", Account.class));
        assertEquals("SELECT id FROM items", byNameAndClass.from("items").build().query());
    }

    @Test
    public void trailingClausesRejectUnsupportedStatementsMissingTableAndDuplicates() {
        assertAll(() -> assertThrows(IllegalStateException.class, () -> PSC.insert("id").usingTTL(60)),
                () -> assertThrows(IllegalStateException.class, () -> PSC.insert("id").ifNotExists()),
                () -> assertThrows(IllegalStateException.class, () -> PSC.insert("id").onlyIf(Filters.isNull("name"))),
                () -> assertThrows(IllegalStateException.class, () -> PSC.insert("value").into("items").onlyIf("value = 1")),
                () -> assertThrows(IllegalStateException.class, () -> PSC.update("account").set("name").ifNotExists()),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("id").from("account").ifExists()),
                () -> assertEquals("IF conditions are valid only for UPDATE and DELETE statements",
                        assertThrows(IllegalStateException.class, () -> PSC.select("id").from("t").onlyIf("a = 1")).getMessage()),
                () -> assertThrows(IllegalStateException.class, () -> PSC.deleteFrom("account").allowFiltering()),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("id").allowFiltering()),
                () -> assertThrows(IllegalStateException.class, () -> PSC.delete("name").usingTimestamp("42")),
                () -> assertThrows(IllegalStateException.class, () -> PSC.delete("name").onlyIf("name = 'old'")),
                () -> assertThrows(IllegalStateException.class, () -> PSC.update("account").set("name").ifExists()),
                () -> assertThrows(IllegalStateException.class, () -> PSC.deleteFrom("account").onlyIf("name = 'old'")),
                () -> assertThrows(IllegalStateException.class, () -> PSC.insert("id").into("account").usingTTL(60).usingTTL(120)),
                () -> assertThrows(IllegalStateException.class, () -> PSC.update("account").set("name").usingTimestamp("1").usingTimestamp("2")),
                () -> assertThrows(IllegalStateException.class,
                        () -> PSC.update("account").set("name").where(Filters.eq("id", 1)).ifExists().onlyIf("name = 'old'")),
                () -> assertThrows(IllegalStateException.class, () -> PSC.insert("id").into("account").ifNotExists().ifNotExists()),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("id").from("account").allowFiltering().allowFiltering()),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("id").from("account").usingTTL(60)),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("id").from("account").usingTimestamp("42")),
                () -> assertThrows(IllegalStateException.class, () -> PSC.deleteFrom("account").usingTTL(60)),
                () -> assertEquals("DELETE FROM account USING TIMESTAMP 42 WHERE id = ?",
                        PSC.deleteFrom("account").usingTimestamp("42").where(Filters.eq("id", 1)).build().query()));

        final CqlBuilder select = PSC.select("value").from("items").where(Filters.eq("value", 1));
        assertThrows(IllegalStateException.class, () -> select.onlyIf(Filters.eq("value", 2)));
        assertEquals("SELECT value FROM items WHERE value = ?", select.build().query());

        final CqlBuilder update = PSC.update("items").set("value").where(Filters.eq("key", 1));
        assertThrows(IllegalArgumentException.class, () -> update.onlyIf(Filters.gt("value", null)));
        assertEquals("UPDATE items SET value = ? WHERE key = ?", update.build().query());
    }

    @Test
    public void onlyIfRejectsMissingOrInvalidConditionsAtomically() {
        assertThrows(IllegalArgumentException.class, () -> PSC.update("account").set("name").where(Filters.eq("id", 1)).onlyIf((String) null));
        assertThrows(IllegalArgumentException.class, () -> PSC.update("account").set("name").where(Filters.eq("id", 1)).onlyIf("   "));
        assertThrows(IllegalArgumentException.class, () -> PSC.update("account").set("name").where(Filters.eq("id", 1)).onlyIf((Condition) null));

        final String expected = "UPDATE account SET first_name = ? WHERE id = ?";

        final CqlBuilder afterBetween = PSC.update("account").set("firstName").where(Filters.eq("id", 1));
        assertThrows(IllegalArgumentException.class, () -> afterBetween.onlyIf(Filters.between("age", 1, 2)));
        assertEquals(expected, afterBetween.build().query());

        final CqlBuilder afterNullInJunction = PSC.update("account").set("firstName").where(Filters.eq("id", 1));
        assertThrows(IllegalArgumentException.class, () -> afterNullInJunction.onlyIf(Filters.and(Filters.eq("status", "x"), Filters.gt("version", null))));
        assertEquals(expected, afterNullInJunction.build().query());

        final CqlBuilder afterNullInElement = PSC.update("account").set("firstName").where(Filters.eq("id", 1));
        assertThrows(IllegalArgumentException.class, () -> afterNullInElement.onlyIf(Filters.in("status", N.asList("a", null))));
        assertEquals(expected, afterNullInElement.build().query());

        final CqlBuilder recovered = PSC.update("account").set("firstName").where(Filters.eq("id", 1));
        assertThrows(IllegalArgumentException.class, () -> recovered.onlyIf(Filters.between("age", 1, 2)));
        final SP recoveredSp = recovered.onlyIf(Filters.eq("status", "inactive")).build();
        assertEquals(expected + " IF status = ?", recoveredSp.query());
        assertEquals(2, recoveredSp.parameters().size());

        final CqlBuilder namedRecovered = NSC.update("account").set(Map.of("name", "new")).where(Filters.eq("id", 1));
        assertThrows(IllegalArgumentException.class,
                () -> namedRecovered.onlyIf(Filters.and(Filters.eq("status", "unused"), Filters.between("version", 1, 2))));
        final SP actual = namedRecovered.onlyIf(Filters.eq("status", "old")).build();
        final SP expectedNamed = NSC.update("account").set(Map.of("name", "new")).where(Filters.eq("id", 1)).onlyIf(Filters.eq("status", "old")).build();
        assertEquals(expectedNamed.query(), actual.query());
        assertEquals(expectedNamed.parameters(), actual.parameters());
        assertEquals(Map.of(0, "name", 1, "id", 2, "status"), ParsedCql.parse(actual.query()).namedParameters());

        final CqlBuilder stringUpdate = PSC.update("account").set("firstName").where(Filters.eq("id", 1));
        assertThrows(IllegalArgumentException.class, () -> stringUpdate.onlyIf("/* c */"));
        assertEquals("UPDATE account SET first_name = ? WHERE id = ? IF status = 1", stringUpdate.onlyIf("status = 1").build().query());

        final CqlBuilder stringDelete = PSC.deleteFrom("account").where(Filters.eq("id", 1));
        assertThrows(IllegalArgumentException.class, () -> stringDelete.onlyIf("-- c"));
        assertEquals("DELETE FROM account WHERE id = ?", stringDelete.build().query());
    }

    @Test
    public void fromRollbackDerivedTableIntoAndProtectedHooksMaintainState() throws Exception {
        final CqlBuilder deleteBuilder = PSC.delete("first--name");
        assertThrows(IllegalArgumentException.class, () -> deleteBuilder.from(Account.class));
        assertNull(entityClassOf(deleteBuilder));
        assertThrows(IllegalArgumentException.class, () -> deleteBuilder.from("account", Account.class));
        assertNull(entityClassOf(deleteBuilder));
        assertThrows(IllegalArgumentException.class, () -> deleteBuilder.from("account"));
        assertThrows(IllegalStateException.class, deleteBuilder::build);

        final CqlBuilder selectBuilder = PSC.select("first--name");
        assertThrows(IllegalArgumentException.class, () -> selectBuilder.from(Account.class));
        assertNull(entityClassOf(selectBuilder));
        assertThrows(IllegalArgumentException.class, () -> selectBuilder.from("account", Account.class));
        assertNull(entityClassOf(selectBuilder));

        final CqlBuilder child = PSC.select("id").from("users").where(Filters.eq("id", 1));
        final CqlBuilder outer = PSC.select("*");
        assertThrows(IllegalArgumentException.class, () -> outer.from(child, "u"));
        assertEquals("SELECT id FROM users WHERE id = ?", child.build().query());
        assertEquals("SELECT * FROM users", outer.from("users").build().query());

        final CqlBuilder closed = PSC.select("id").from("users");
        closed.build();
        assertThrows(IllegalStateException.class, () -> closed.from(PSC.select("id"), "u"));
        assertThrows(IllegalStateException.class, () -> PSC.update("account").from(PSC.select("id"), "u"));

        final CqlBuilder insert = PSC.insert("firstName");
        assertThrows(IllegalArgumentException.class, () -> insert.into("account a", Account.class));
        assertEquals("INSERT INTO account (first_name) VALUES (?)", insert.into("account", Account.class).build().query());
        assertThrows(IllegalArgumentException.class, () -> PSC.insert("firstName").into((Class<?>) null));
        assertThrows(IllegalStateException.class, () -> PSC.update("account").into(Account.class));

        final CqlBuilder conditionBuilder = PSC.select("id").from("account");
        assertThrows(IllegalArgumentException.class, () -> conditionBuilder.appendCondition(null));
        assertEquals("SELECT id FROM account", conditionBuilder.build().query());

        final CqlBuilder fromBuilder = PSC.select("id");
        assertThrows(IllegalArgumentException.class, () -> fromBuilder.appendOperationBeforeFrom(null));
        assertEquals("SELECT id FROM account", fromBuilder.from("account").build().query());

        final CqlBuilder updateBuilder = PSC.update("account").set("firstName");
        assertThrows(IllegalStateException.class, () -> updateBuilder.appendOperationBeforeFrom(null));
        updateBuilder.build();
    }

    // ---- Diagnostics, aliases & table references ----

    @Test
    public void diagnosticsIdentifyInvalidExpressionsDuplicateColumnsAndPrimaryKeyWrites() {
        final IllegalArgumentException blank = assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("  "));
        assertTrue(blank.getMessage().contains("SET expression"), blank::getMessage);

        final IllegalArgumentException duplicate = assertThrows(IllegalArgumentException.class, () -> PSC.insert("firstName", "first_name").into("t").build());
        assertTrue(duplicate.getMessage().contains("Duplicate CQL column"), duplicate::getMessage);

        final IllegalArgumentException key = assertThrows(IllegalArgumentException.class, () -> PSC.delete("id").from(Keyed.class).build());
        assertTrue(key.getMessage().contains("Cannot modify a primary-key column"), key::getMessage);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = { "", " ", "a\"b", "a`b", "a\rb", "a\nb", "a--b", "a/*b", "a*/b" })
    public void unsafeColumnAliasesAreRejectedBeforeRendering(final String alias) {
        assertThrows(IllegalArgumentException.class, () -> PSC.select(Collections.singletonMap("value", alias)).from("items").build());
    }

    @ParameterizedTest
    @ValueSource(strings = { "1items", "_items", "1ks.items", "ks.1items", "ks._items" })
    public void unquotedTablePartsMustStartWithALetter(final String tableName) {
        final CqlBuilder select = PSC.select("id");
        assertThrows(IllegalArgumentException.class, () -> select.from(tableName));
        assertEquals("SELECT id FROM items", select.from("items").build().query());

        final CqlBuilder insert = PSC.insert("id");
        assertThrows(IllegalArgumentException.class, () -> insert.into(tableName));
        assertEquals("INSERT INTO items (id) VALUES (?)", insert.into("items").build().query());

        assertThrows(IllegalArgumentException.class, () -> PSC.update(tableName));
        assertThrows(IllegalArgumentException.class, () -> PSC.deleteFrom(tableName));
    }

    @Test
    public void tableReferenceRulesAcceptValidIdentifiersAndRejectAliasesMultiTablesAndInvalidChars() {
        assertEquals("SELECT id FROM item_2", PSC.select("id").from("item_2").build().query());
        assertEquals("SELECT id FROM ks_2.item_2", PSC.select("id").from("ks_2.item_2").build().query());

        final String quotedTable = "\"key space\".\"user table\"";
        assertEquals("SELECT id FROM " + quotedTable, PSC.select("id").from(quotedTable).build().query());
        assertEquals("SELECT id FROM simplex . users", PSC.select("id").from("simplex . users").build().query());

        final String nullAlias = PSC.selectFrom(Users.class, (String) null).build().query();
        assertTrue(nullAlias.contains("FROM simplex.users") && !nullAlias.contains("simplex.users u"), nullAlias);

        final IllegalArgumentException trailingDot = assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("users."));
        assertEquals(
                "expr must be one CQL table name (optionally keyspace-qualified); aliases, joins, subqueries, and multiple tables are not supported: users.",
                trailingDot.getMessage());

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(Users.class, "u")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from(Users.class, "u")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account a")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account AS a")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account a", Account.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from(new String[] { "account", "other_account" })),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account", "other_account")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from(N.asList("account", "other_account"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account, other_account")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("account JOIN other_account ON account.id = other_account.id")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("(SELECT id FROM account) nested")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.delete("name").from("account a")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("id").into("account a")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("account a")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.deleteFrom("account a")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("\"\"")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("id").from("\"account")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("value").from("~ab")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("value").from("a~b")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("value").from("a b")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("value").into("a.")));
    }

    // ---- Mapped @Column quote and semicolon validation ----

    @Test
    public void mappedColumnWithUnclosedQuoteIsRejectedInEveryStatementKind() {
        final Class<?> c = QuoteColumnEntity.class;
        final List<Supplier<Object>> statements = List.of(() -> PSC.selectFrom(c).build(), () -> PSC.selectFrom(c).build(), () -> PSC.select(c).from(c).build(),
                () -> PSC.select(c).from("t").build(), () -> PSC.select(c).from("t", c).build(), () -> PSC.select(c, Set.of("id")).from(c).build(),
                () -> PSC.select("id").from(c).where(Filters.eq("x", 1)).build(),
                () -> PSC.select("id").from(c).where(Filters.eq("id", 1)).orderBy("x").build(), () -> PSC.insertInto(c).build(),
                () -> PSC.insert(quoteEntity("1")).into(c).usingTTL(60).usingTimestamp(5).build(),
                () -> PSC.batchInsert(List.of(quoteEntity("1"), quoteEntity("2"))).into(c).usingTTL(60).build(),
                () -> PSC.update(c).where(Filters.eq("id", 1)).build(), () -> PSC.update(c).set("x").where(Filters.eq("id", 1)).build(),
                () -> PSC.update("t", c).set("x").where(Filters.eq("id", 1)).build(), () -> PSC.update("t").set(c).where(Filters.eq("id", 1)).build(),
                () -> PSC.update(c).set("other").where(Filters.eq("id", 1)).onlyIf(Filters.eq("x", 2)).build(),
                () -> PSC.delete(c).from(c).where(Filters.eq("id", 1)).build(), () -> PSC.deleteFrom(c).where(Filters.eq("x", 1)).build(),
                () -> NSC.selectFrom(c).where(Filters.eq("id", 1)).build());

        for (int i = 0; i < statements.size(); i++) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, statements.get(i)::get, "statement #" + i);
            assertTrue(e.getMessage().contains("unclosed CQL string literal"), "statement #" + i + ": " + e.getMessage());
        }

        assertAll(
                () -> assertEquals("SELECT id AS \"id\", \"it's\" AS \"x\" FROM quoted_identifier_column_entity",
                        PSC.selectFrom(QuotedIdentifierColumnEntity.class).build().query()),
                () -> assertEquals("UPDATE quoted_identifier_column_entity SET \"it's\" = ? WHERE id = ?",
                        PSC.update(QuotedIdentifierColumnEntity.class).where(Filters.eq("id", 1)).build().query()));
    }

    @Test
    public void mappedQuotedColumnFailuresAreLocalAndEmptyQuotedIdentifiersRenderUnchanged() {
        final IllegalArgumentException full = assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(OpenIdentifierEntity.class).build());
        assertTrue(full.getMessage().contains("unclosed CQL quoted identifier"), full.getMessage());

        final CqlBuilder select = PSC.select("id").from(OpenIdentifierEntity.class);
        final IllegalArgumentException predicate = assertThrows(IllegalArgumentException.class, () -> select.where(Filters.eq("broken", "bad")));
        assertTrue(predicate.getMessage().contains("unclosed CQL quoted identifier"), predicate.getMessage());
        final SP result = select.where(Filters.eq("id", "ok")).build();
        assertEquals("SELECT id AS \"id\" FROM open_identifier_entity WHERE id = ?", result.query());
        assertEquals(List.of("ok"), result.parameters());

        assertThrows(IllegalArgumentException.class, () -> PSC.select(OpenQuoteEntity.class).from("t").build());
        assertEquals("SELECT \"\" AS \"label\" FROM t", PSC.select(EmptyQuoteEntity.class).from("t").build().query());

        assertThrows(IllegalArgumentException.class, () -> PSC.delete("label").from(OpenQuoteEntity.class).build());
        assertEquals("DELETE \"\" FROM empty_quote_entity", PSC.delete("label").from(EmptyQuoteEntity.class).build().query());
    }

    @Test
    public void columnsWithTopLevelSemicolonAreRejected() {
        final List<Map<String, Object>> badRows = List.of(Map.of("a;b", 1), Map.of("a;b", 2));
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(badRows).into("t").usingTTL(5)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.batchInsert(badRows).into("t").ifNotExists()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(Map.of("a;b", 1)).into("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("a;b").into("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a;b").from("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a", "b;c").from("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.delete("a;b").from("t")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("a;b").where(Filters.eq("id", 1))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(Filters.eq("a;b", 1))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").orderBy("a;b")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(SemicolonColumnEntity.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> NSC.selectFrom(SemicolonColumnEntity.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(SemicolonColumnEntity.class).into(SemicolonColumnEntity.class)));
    }

    // ---- Helpers & fixtures ----

    static Stream<Arguments> allDsls() {
        return Stream.of(Arguments.of("NSB", NSB), Arguments.of("NSC", NSC), Arguments.of("NAC", NAC), Arguments.of("NLC", NLC), Arguments.of("PSB", PSB),
                Arguments.of("PSC", PSC), Arguments.of("PAC", PAC), Arguments.of("PLC", PLC), Arguments.of("SCCB", SCCB), Arguments.of("ACCB", ACCB),
                Arguments.of("LCCB", LCCB));
    }

    private static Object entityClassOf(final CqlBuilder builder) throws Exception {
        final Field field = AbstractQueryBuilder.class.getDeclaredField("_entityClass");
        field.setAccessible(true);
        return field.get(builder);
    }

    private static QuoteColumnEntity quoteEntity(final String id) {
        final QuoteColumnEntity entity = new QuoteColumnEntity();
        entity.setId(id);
        entity.setX("v" + id);
        return entity;
    }

    public static class Keyed {
        @Id
        public long id;
        public String name;
    }

    public static class LongDateFormatEntity {
        private long id;
        @JsonXmlField(dateFormat = "long")
        private LocalDate day;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }
    }

    @Table(name = "a b")
    public static class BadTableEntity {
        private long id;
        private String name;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class QuoteColumnEntity {
        @Id
        private String id;
        @Column("it's")
        private String x;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getX() {
            return x;
        }

        public void setX(final String x) {
            this.x = x;
        }
    }

    public static class QuotedIdentifierColumnEntity {
        @Id
        private String id;
        @Column("\"it's\"")
        private String x;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getX() {
            return x;
        }

        public void setX(final String x) {
            this.x = x;
        }
    }

    public static class OpenIdentifierEntity {
        public String id;
        @Column("\"open")
        public String broken;
    }

    public static class OpenQuoteEntity {
        @Column("\"unterminated")
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class EmptyQuoteEntity {
        @Column("\"\"")
        private String label;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public static class SemicolonColumnEntity {
        @Id
        private String id;
        @Column("a;b")
        private String ab;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getAb() {
            return ab;
        }

        public void setAb(final String ab) {
            this.ab = ab;
        }
    }
}
