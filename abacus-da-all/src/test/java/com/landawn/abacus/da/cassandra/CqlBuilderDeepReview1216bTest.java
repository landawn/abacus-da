/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.NSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.SCCB;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.N;

/**
 * Deep review 2026-12-16b of {@link CqlBuilder}: executes every {@code // Output:} / {@code // Result:} example of the
 * {@code CqlBuilder} Javadoc against the code, so a later behavior change that makes an example lie fails here, and pins a few
 * clause-ordering rules the review re-verified (USING/IF placement per statement kind, per-row batch clauses).
 *
 * <p>The Javadoc examples assume the {@link Account} entity below: {@code @Id Long id} plus {@code firstName}, {@code lastName},
 * {@code email} and {@code createdDate}.</p>
 */
public class CqlBuilderDeepReview1216bTest {

    /** The entity the {@code CqlBuilder} Javadoc examples are written against. */
    public static class Account {
        @Id
        private Long id;
        private String firstName;
        private String lastName;
        private String email;
        private Date createdDate;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getLastName() {
            return lastName;
        }

        public void setLastName(final String lastName) {
            this.lastName = lastName;
        }

        public String getEmail() {
            return email;
        }

        public void setEmail(final String email) {
            this.email = email;
        }

        public Date getCreatedDate() {
            return createdDate;
        }

        public void setCreatedDate(final Date createdDate) {
            this.createdDate = createdDate;
        }
    }

    @Test
    public void classJavadocExamples() {
        assertEquals("SELECT id, name, email FROM users WHERE status = ?",
                PSC.select("id", "name", "email").from("users").where(Filters.eq("status", "active")).build().query());
        assertEquals("INSERT INTO user_sessions (id, session_token, created_at) VALUES (?, ?, ?) USING TTL 3600",
                PSC.insert("id", "sessionToken", "createdAt").into("user_sessions").usingTTL(3600).build().query());
        assertEquals("UPDATE users SET last_login = ? WHERE id = ? IF status = ?",
                PSC.update("users").set("lastLogin").where(Filters.eq("id", 1)).onlyIf(Filters.eq("status", "active")).build().query());
        assertEquals("DELETE FROM expired_sessions WHERE id = ? IF EXISTS",
                PSC.deleteFrom("expired_sessions").where(Filters.eq("id", 2)).ifExists().build().query());
    }

    @Test
    public void placeholderJavadocExamples() {
        assertEquals("?, ?, ?", CqlBuilder.repeatPlaceholders(3));
        assertEquals("", CqlBuilder.repeatPlaceholders(0));
        assertEquals("SELECT * FROM users WHERE id IN (?, ?, ?, ?, ?)", "SELECT * FROM users WHERE id IN (" + CqlBuilder.repeatPlaceholders(5) + ")");
    }

    @Test
    public void usingJavadocExamples() {
        assertEquals("INSERT INTO users (name, email) VALUES (?, ?) USING TTL 3600", PSC.insert("name", "email").into("users").usingTTL(3600).build().query());
        assertEquals("UPDATE users USING TTL 7200 SET status = ? WHERE id = ?",
                PSC.update("users").set("status").where(Filters.eq("id", 123)).usingTTL(7200).build().query());
        assertEquals("INSERT INTO users (name, email) VALUES (?, ?) USING TTL 7200",
                PSC.insert("name", "email").into("users").usingTTL("7200").build().query());

        final Date date = new Date(1_700_000_000_123L);
        assertEquals("INSERT INTO events (id, data) VALUES (?, ?) USING TIMESTAMP 1700000000123000",
                PSC.insert("id", "data").into("events").usingTimestamp(date).build().query());
        assertEquals("UPDATE users USING TIMESTAMP 1700000000123000 SET last_login = ? WHERE id = ?",
                PSC.update("users").set("lastLogin").where(Filters.eq("id", 123)).usingTimestamp(date.getTime()).build().query());
        assertEquals("INSERT INTO events (id, data) VALUES (?, ?) USING TIMESTAMP 1725000000123456",
                PSC.insert("id", "data").into("events").usingTimestampMicros(1_725_000_000_123_456L).build().query());
        assertEquals("INSERT INTO users (id, name, created_at) VALUES (?, ?, ?) USING TIMESTAMP 1700000000123000",
                PSC.insert("id", "name", "createdAt").into("users").usingTimestamp("1700000000123000").build().query());
    }

    @Test
    public void conditionalJavadocExamples() {
        assertEquals("UPDATE users SET status = ? WHERE id = ? IF status = 'inactive'",
                PSC.update("users").set("status").where(Filters.eq("id", 123)).onlyIf("status = 'inactive'").build().query());
        assertEquals("DELETE FROM users WHERE id = ? IF version = 1",
                PSC.deleteFrom("users").where(Filters.eq("id", 123)).onlyIf("version = 1").build().query());
        assertEquals("DELETE FROM users WHERE id = ? IF version = ?",
                PSC.deleteFrom("users").where(Filters.eq("id", 123)).onlyIf(Filters.eq("version", 1)).build().query());
        assertEquals("UPDATE users SET status = ? WHERE id = ? IF status = ? AND retry_count < ?",
                PSC.update("users")
                        .set("status")
                        .where(Filters.eq("id", 123))
                        .onlyIf(Filters.and(Filters.eq("status", "inactive"), Filters.lt("retryCount", 3)))
                        .build()
                        .query());
        assertEquals("UPDATE users SET last_login = ? WHERE id = ? IF EXISTS",
                PSC.update("users").set("lastLogin").where(Filters.eq("id", 123)).ifExists().build().query());
        assertEquals("DELETE FROM users WHERE id = ? IF EXISTS", PSC.deleteFrom("users").where(Filters.eq("id", 123)).ifExists().build().query());
        assertEquals("INSERT INTO users (id, name, email) VALUES (?, ?, ?) IF NOT EXISTS",
                PSC.insert("id", "name", "email").into("users").ifNotExists().build().query());
    }

    @Test
    public void selectJavadocExamples() {
        assertEquals("SELECT id, name, age FROM users WHERE age > ? ALLOW FILTERING",
                PSC.select("id", "name", "age").from("users").where(Filters.gt("age", 18)).allowFiltering().build().query());
        assertEquals("SELECT * FROM events WHERE type = ? AND timestamp >= ? ALLOW FILTERING",
                PSC.select("*")
                        .from("events")
                        .where(Filters.and(Filters.eq("type", "login"), Filters.ge("timestamp", new Date())))
                        .allowFiltering()
                        .build()
                        .query());
        assertEquals("SELECT id, name FROM app.users", PSC.select("id", "name").from("app.users").build().query());
        assertEquals("SELECT a FROM t WHERE a = 1 ALLOW FILTERING", PSC.select("a").from("t").where("a = 1").append("ALLOW FILTERING").build().query());
        assertEquals("SELECT COUNT(*) FROM account WHERE status = ?",
                PSC.select("COUNT(*)").from("account").where(Filters.eq("status", "active")).build().query());
        assertEquals("SELECT WRITETIME(last_update_time) AS lastUpdatedAt FROM account",
                PSC.select("WRITETIME(lastUpdateTime) AS lastUpdatedAt").from("account").build().query());
        assertEquals("SELECT id, first_name AS \"firstName\", last_name AS \"lastName\", email FROM account WHERE status = ?",
                PSC.select("id", "firstName", "lastName", "email").from("account").where(Filters.eq("status", "active")).build().query());
        assertEquals("SELECT id, first_name AS \"firstName\", last_name AS \"lastName\" FROM account",
                PSC.select(Arrays.asList("id", "firstName", "lastName")).from("account").build().query());

        final Map<String, String> columnAliases = new LinkedHashMap<>();
        columnAliases.put("firstName", "fname");
        columnAliases.put("lastName", "lname");
        columnAliases.put("emailAddress", "email");
        assertEquals("SELECT first_name AS \"fname\", last_name AS \"lname\", email_address AS \"email\" FROM account",
                PSC.select(columnAliases).from("account").build().query());

        final String entityColumns = "SELECT id AS \"id\", first_name AS \"firstName\", last_name AS \"lastName\", email AS \"email\", created_date AS \"createdDate\" FROM account";
        assertEquals(entityColumns, PSC.select(Account.class).from("account").build().query());
        assertEquals(entityColumns + " WHERE status = ?", PSC.selectFrom(Account.class).where(Filters.eq("status", "active")).build().query());
        assertEquals("SELECT count(*) FROM account WHERE status = ?", PSC.count("account").where(Filters.eq("status", "active")).build().query());
        assertEquals("SELECT count(*) FROM account WHERE status = ?", PSC.count(Account.class).where(Filters.eq("status", "active")).build().query());

        final Condition cond = Filters.and(Filters.eq("firstName", "John"), Filters.ge("loginCount", 10));
        assertEquals("first_name = ? AND login_count >= ?", PSC.renderCondition(cond, Account.class).build().query());
    }

    @Test
    public void insertJavadocExamples() {
        assertEquals("INSERT INTO account (first_name) VALUES (?)", PSC.insert("firstName").into("account").build().query());
        assertEquals("INSERT INTO account (first_name, last_name, email) VALUES (?, ?, ?)",
                PSC.insert("firstName", "lastName", "email").into("account").build().query());
        assertEquals("INSERT INTO account (first_name, last_name, email) VALUES (?, ?, ?)",
                PSC.insert(Arrays.asList("firstName", "lastName", "email")).into("account").build().query());
        assertEquals("INSERT INTO account (id, first_name, last_name, email, created_date) VALUES (?, ?, ?, ?, ?)",
                PSC.insert(Account.class).into("account").build().query());
        assertEquals("INSERT INTO account (id, first_name, last_name, email) VALUES (?, ?, ?, ?)",
                PSC.insert(Account.class, N.asSet("createdDate", "modifiedDate")).into("account").build().query());
        assertEquals("INSERT INTO account (id, first_name, last_name, email, created_date) VALUES (?, ?, ?, ?, ?)",
                PSC.insertInto(Account.class).build().query());
        assertEquals("INSERT INTO account (first_name, last_name, email) VALUES (?, ?, ?)",
                PSC.insertInto(Account.class, N.asSet("id", "createdDate")).build().query());

        final Account account = new Account();
        account.setFirstName("John");
        account.setLastName("Doe");
        account.setEmail("john.doe@example.com");
        account.setCreatedDate(new Date());

        final SP sp = PSC.insert(account, N.asSet("createdDate")).into("account").build();
        assertEquals("INSERT INTO account (first_name, last_name, email) VALUES (?, ?, ?)", sp.query());
        assertEquals(List.of("John", "Doe", "john.doe@example.com"), sp.parameters());
    }

    @Test
    public void updateAndDeleteJavadocExamples() {
        assertEquals("UPDATE account SET first_name = ?, last_name = ? WHERE id = ?",
                PSC.update("account").set("firstName").set("lastName").where(Filters.eq("id", 1)).build().query());
        assertEquals("UPDATE account SET first_name = ?, last_modified = ? WHERE id = ?",
                PSC.update("account", Account.class).set("firstName").set("lastModified").where(Filters.eq("id", 1)).build().query());
        assertEquals("UPDATE account SET status = ? WHERE id = ?", PSC.update(Account.class).set("status").where(Filters.eq("id", 1)).build().query());
        assertEquals("UPDATE account SET first_name = ?, last_name = ?, email = ? WHERE id = ?",
                PSC.update(Account.class, N.asSet("createdDate")).where(Filters.eq("id", 1)).build().query());

        assertEquals("DELETE first_name FROM account WHERE id = ?", PSC.delete("firstName").from("account").where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE first_name, last_name, email FROM account WHERE id = ?",
                PSC.delete("firstName", "lastName", "email").from("account").where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE first_name, last_name, email FROM account WHERE id = ?",
                PSC.delete(Arrays.asList("firstName", "lastName", "email")).from("account").where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE first_name, last_name, email, created_date FROM account WHERE id = ?",
                PSC.delete(Account.class).from("account").where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE first_name, last_name FROM account WHERE id = ?",
                PSC.delete(Account.class, N.asSet("email", "createdDate")).from("account").where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE first_name, last_name FROM account WHERE id = ?",
                PSC.delete("firstName", "lastName").from(Account.class).where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE FROM account WHERE status = ?", PSC.deleteFrom("account").where(Filters.eq("status", "inactive")).build().query());
        assertEquals("DELETE FROM account WHERE last_login_date < ?",
                PSC.deleteFrom("account", Account.class).where(Filters.lt("lastLoginDate", new Date())).build().query());
        assertEquals("DELETE FROM account WHERE id = ?", PSC.deleteFrom(Account.class).where(Filters.eq("id", 1)).build().query());
    }

    /**
     * USING goes right before SET for UPDATE, before WHERE for DELETE, and after IF NOT EXISTS for INSERT, whatever the call
     * order; a second option joins the first with AND; and update(entityClass) keeps its implicit SET list pending behind an
     * early USING clause (expanded by where(...)).
     */
    @Test
    public void usingClausePlacementIsIndependentOfCallOrder() {
        assertEquals("UPDATE account USING TTL 5 AND TIMESTAMP 6000 SET first_name = ?, last_name = ?, email = ?, created_date = ? WHERE id = ?",
                PSC.update(Account.class).usingTTL(5).usingTimestamp(6).where(Filters.eq("id", 1)).build().query());
        assertEquals("UPDATE account USING TTL 5 AND TIMESTAMP 8000 SET first_name = ? WHERE id = ?",
                PSC.update(Account.class).set("firstName").usingTTL(5).where(Filters.eq("id", 1)).usingTimestamp(8).build().query());
        assertEquals("DELETE first_name FROM account USING TIMESTAMP 9000 WHERE id = ?",
                PSC.delete("firstName").from(Account.class).usingTimestamp(9).where(Filters.eq("id", 1)).build().query());
        assertEquals("DELETE FROM t USING TIMESTAMP 3000 WHERE id = ?", PSC.deleteFrom("t").where(Filters.eq("id", 1)).usingTimestamp(3).build().query());
        assertEquals("INSERT INTO t (a) VALUES (?) IF NOT EXISTS USING TTL 5", PSC.insert("a").into("t").usingTTL(5).ifNotExists().build().query());
        assertEquals("UPDATE t USING TTL 5 SET a = ? WHERE id = ? IF EXISTS",
                PSC.update("t").set("a").where(Filters.eq("id", 1)).ifExists().usingTTL(5).build().query());
    }

    /** A batch INSERT carries every clause on each row, in INSERT's own order (IF NOT EXISTS before USING). */
    @Test
    public void batchInsertClausesArePerRow() {
        final Map<String, Object> row0 = new LinkedHashMap<>();
        row0.put("a", 1);
        row0.put("b", 2);
        final Map<String, Object> row1 = new LinkedHashMap<>();
        row1.put("b", 3);
        row1.put("a", 4);

        final SP sp = NSC.batchInsert(List.of(row0, row1)).into("t").usingTTL(3).ifNotExists().build();
        assertEquals("BEGIN BATCH INSERT INTO t (a, b) VALUES (:a_0, :b_0) IF NOT EXISTS USING TTL 3;"
                + " INSERT INTO t (a, b) VALUES (:a_1, :b_1) IF NOT EXISTS USING TTL 3; APPLY BATCH", sp.query());
        // Values follow the first row's column order, whatever the key order of a later row.
        assertEquals(List.of(1, 2, 4, 3), sp.parameters());

        // A ';' inside an inlined string literal is not a statement separator for the per-row rewrite.
        assertEquals(
                "BEGIN BATCH INSERT INTO t (a) VALUES ('x;y') IF NOT EXISTS USING TTL 5; INSERT INTO t (a) VALUES ('it''s; USING')"
                        + " IF NOT EXISTS USING TTL 5; APPLY BATCH",
                SCCB.batchInsert(List.of(Map.of("a", "x;y"), Map.of("a", "it's; USING"))).into("t").usingTTL(5).ifNotExists().build().query());
    }

    /** Named IN markers are numbered and never collide with a column whose name ends in a digit. */
    @Test
    public void namedInMarkersDoNotCollide() {
        final SP sp = NSC.select("a").from("t").where(Filters.and(Filters.in("a", List.of(1, 2)), Filters.eq("a1", 3))).build();
        assertEquals("SELECT a FROM t WHERE a IN (:a1, :a2) AND a1 = :a1_2", sp.query());
        assertEquals(List.of(1, 2, 3), sp.parameters());

        assertEquals("UPDATE t SET b = :b WHERE id = :id IF b IN (:b1, :b2)",
                NSC.update("t").set("b").where(Filters.eq("id", 1)).onlyIf(Filters.in("b", List.of(1, 2))).build().query());
    }
}
