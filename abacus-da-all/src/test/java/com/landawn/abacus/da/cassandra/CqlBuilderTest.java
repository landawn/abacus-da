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
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.DoubleAccumulator;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.datastax.driver.core.Duration;
import com.datastax.oss.driver.api.core.data.CqlDuration;
import com.google.common.util.concurrent.AtomicDouble;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.entity.Account;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SortDirection;
import com.landawn.abacus.query.SqlDialect;
import com.landawn.abacus.query.SqlDialect.SqlPolicy;
import com.landawn.abacus.query.condition.And;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.Criteria;
import com.landawn.abacus.query.condition.Operator;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.MutableDouble;
import com.landawn.abacus.util.MutableFloat;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.OperationType;
import com.landawn.abacus.util.Tuple;

public class CqlBuilderTest extends TestBase {

    private static final List<String> CQL_NAMES_CONTAINING_RELATIONAL_NAMES = List.of("ScyllaDB-mysql", "AstraDB2", "Astra DB2", "Cassandra on SQL Server",
            "mysql-cassandra-bridge", "cassandra-db2-compat", "keyspaces-mysql-proxy", "Amazon Keyspaces (oracle)", "ScyllaDB5.oracle",
            "Scylla MariaDB gateway", "Cassandra-SQLServer", "cassandra postgres fdw", "Astra sqlite cache", "ScyllaDB-h2c", "AstraDB/H2");

    private static final char BACKSLASH = (char) 92;

    // ---- Placeholder helpers ----

    @Test
    @SuppressWarnings("deprecation")
    public void repeatPlaceholdersAndDeprecatedAlias() {
        assertEquals("", CqlBuilder.repeatPlaceholders(0));
        assertEquals("?", CqlBuilder.repeatPlaceholders(1));
        assertEquals("?, ?, ?", CqlBuilder.repeatPlaceholders(3));
        assertEquals("?, ?, ?, ?, ?", CqlBuilder.repeatPlaceholders(5));
        assertEquals(CqlBuilder.repeatPlaceholders(3), CqlBuilder.repeatQM(3));
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.repeatPlaceholders(-1));
    }

    // ---- Dialect validation, caching & DSL policy pairings ----

    @ParameterizedTest(name = "{0}")
    @MethodSource("allDsls")
    public void dslPolicyPairingsRenderExpectedColumnsPlaceholdersAndStatements(final String name, final CqlBuilder.Dsl dsl, final String firstCol,
            final String eqRhs, final String renderExpected) {
        final String select = dsl.select("firstName").from("account").where(Filters.eq("id", 123)).build().query();
        assertTrue(select.contains(firstCol), name + ": " + select);
        assertTrue(select.endsWith("= " + eqRhs), name + ": " + select);

        final String rendered = dsl.renderCondition(Filters.eq("firstName", "John"), Account.class).build().query().trim();
        assertEquals(renderExpected, rendered, name);

        assertNotNull(dsl.select("a").from("t").build().query(), name);
        assertNotNull(dsl.insert("a").into("t").build().query(), name);
        assertNotNull(dsl.update("t").set("a = 'x'").build().query(), name);
        assertNotNull(dsl.deleteFrom("t").build().query(), name);
        assertNotNull(dsl.count("t").build().query(), name);
    }

    @Test
    public void dslForDialectCachesKnownDialectsAndValidatesPolicies() {
        assertSame(PSC, CqlBuilder.Dsl.forDialect(PSC.sqlDialect));

        final CqlBuilder.Dsl custom = CqlBuilder.Dsl
                .forDialect(SqlDialect.builder().namingPolicy(NamingPolicy.SNAKE_CASE).sqlPolicy(SqlPolicy.PARAMETERIZED_SQL).build());
        assertNotNull(custom);
        assertEquals("SELECT value FROM items", custom.select("value").from("items").build().query());

        final CqlBuilder.Dsl defaultNaming = CqlBuilder.Dsl.forDialect(SqlDialect.builder().build());
        assertNotNull(defaultNaming);
        assertEquals("SELECT value FROM items", defaultNaming.select("value").from("items").build().query());

        final SqlDialect.SqlDialectBuilder kebab = SqlDialect.builder().namingPolicy(NamingPolicy.KEBAB_CASE).sqlPolicy(SqlPolicy.PARAMETERIZED_SQL);
        assertThrows(IllegalArgumentException.class, kebab::build);
    }

    @Test
    public void dialectValidationAcceptsCqlProductsAndRejectsRelationalAndBacktickDialects() {
        for (final String name : List.of("ScyllaDB", "Amazon Keyspaces", "DataStax Astra DB", "Apache Cassandra", "SCYLLA", "ASTRA")) {
            final SqlDialect dialect = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of(name, "1.0")).build();
            assertEquals("SELECT id FROM t", CqlBuilder.Dsl.forDialect(dialect).select("id").from("t").build().query(), name);
            assertEquals("SELECT id FROM t", new CqlBuilder.Dsl(dialect).select("id").from("t").build().query(), name);
        }

        for (final String name : List.of("MySQL", "MariaDB", "PostgreSQL", "Microsoft SQL Server", "Oracle Database 19c", "DB2", "H2", "SQLite", "SQL Server",
                "Pastrami-H2", "Disastrous H2", "Astral-MySQL", "NotCassandra Oracle")) {
            final SqlDialect dialect = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of(name)).build();
            assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(dialect), name);
            assertThrows(IllegalArgumentException.class, () -> new CqlBuilder.Dsl(dialect), name);
            assertThrows(IllegalArgumentException.class, () -> new CqlBuilder(dialect) {
            }, name);
        }

        final SqlDialect backtickOnly = SqlDialect.builder().identifierQuote(SqlDialect.IdentifierQuote.BACKTICK).build();
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(backtickOnly));
        assertThrows(IllegalArgumentException.class, () -> new CqlBuilder(backtickOnly) {
        });

        for (final String name : List.of("ScyllaDB", "ScyllaDB-mysql", "mysql-cassandra-bridge")) {
            final SqlDialect dialect = SqlDialect.builder()
                    .productInfo(SqlDialect.ProductInfo.of(name))
                    .identifierQuote(SqlDialect.IdentifierQuote.BACKTICK)
                    .build();
            assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(dialect), name);
            assertThrows(IllegalArgumentException.class, () -> new CqlBuilder(dialect) {
            }, name);
            assertNotNull(CqlBuilder.Dsl.forDialect(dialect.toBuilder().identifierQuote(null).build()), name);
        }
    }

    @Test
    public void cqlProductNamesContainingRelationalSubstringsRenderPlainCql() {
        for (final SqlPolicy sqlPolicy : List.of(SqlPolicy.RAW_SQL, SqlPolicy.PARAMETERIZED_SQL, SqlPolicy.NAMED_SQL)) {
            final SqlDialect unnamed = SqlDialect.builder().namingPolicy(NamingPolicy.SNAKE_CASE).sqlPolicy(sqlPolicy).build();
            final CqlBuilder.Dsl plain = CqlBuilder.Dsl.forDialect(unnamed);

            for (final String name : CQL_NAMES_CONTAINING_RELATIONAL_NAMES) {
                final CqlBuilder.Dsl dsl = CqlBuilder.Dsl.forDialect(unnamed.toBuilder().productInfo(SqlDialect.ProductInfo.of(name, "1.0")).build());

                for (final Map.Entry<String, Function<CqlBuilder.Dsl, SP>> statement : dialectProbeStatements().entrySet()) {
                    final String label = name + " / " + sqlPolicy + " / " + statement.getKey();
                    final SP expected = statement.getValue().apply(plain);
                    final SP actual = statement.getValue().apply(dsl);
                    assertEquals(expected.query(), actual.query(), label);
                    assertEquals(expected.parameters(), actual.parameters(), label);
                }
            }
        }

        final SqlDialect collidingName = SqlDialect.builder()
                .namingPolicy(NamingPolicy.CAMEL_CASE)
                .sqlPolicy(SqlPolicy.NAMED_SQL)
                .identifierQuote(SqlDialect.IdentifierQuote.DOUBLE_QUOTE)
                .productInfo(SqlDialect.ProductInfo.of("ScyllaDB-mysql", "5.4"))
                .build();
        final SqlDialect cqlName = collidingName.toBuilder().productInfo(SqlDialect.ProductInfo.of("ScyllaDB", "5.4")).build();
        final SqlDialect unnamed = collidingName.toBuilder().productInfo(null).build();

        final CqlBuilder.Dsl collidingDsl = CqlBuilder.Dsl.forDialect(collidingName);
        final CqlBuilder fromDsl = collidingDsl.select("firstName").from("account");
        final CqlBuilder fromConstructor = new CqlBuilder(collidingName) {
        };
        final CqlBuilder ofCqlName = CqlBuilder.Dsl.forDialect(cqlName).select("firstName").from("account");

        try {
            assertSame(collidingName, collidingDsl.sqlDialect);
            assertEquals(unnamed, fromDsl.sqlDialect());
            assertNull(fromDsl.sqlDialect().productInfo());
            assertEquals(unnamed, fromConstructor.sqlDialect());
            assertSame(cqlName, ofCqlName.sqlDialect());
        } finally {
            fromDsl.build();
            ofCqlName.build();
            try {
                fromConstructor.build();
            } catch (final RuntimeException ignored) {
                // No statement started; build() still releases the builder.
            }
        }
    }

    // ---- Raw CQL literal formatting ----

    @Test
    @SuppressWarnings("deprecation")
    public void rawBuilderEscapesSingleQuotesAndRendersBareUuidLiterals() {
        final String escaped = SCCB.select("firstName").from("account").where(Filters.eq("lastName", "O'Brien")).build().query();
        assertTrue(escaped.contains("last_name = 'O''Brien'") && !escaped.contains("\\"), escaped);

        final UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        assertEquals("SELECT first_name AS \"firstName\" FROM account WHERE id = 123e4567-e89b-12d3-a456-426614174000",
                SCCB.select("firstName").from("account").where(Filters.eq("id", uuid)).build().query());
        assertEquals("INSERT INTO account (id) VALUES (123e4567-e89b-12d3-a456-426614174000)",
                SCCB.insert(N.asMap("id", uuid)).into("account").build().query());
        assertEquals("UPDATE account SET ownerId = 123e4567-e89b-12d3-a456-426614174000 WHERE id = 1",
                LCCB.update("account").set(N.asMap("ownerId", uuid)).where(Filters.eq("id", 1)).build().query());
        assertEquals("SELECT first_name AS \"firstName\" FROM account WHERE id = '123e4567-e89b-12d3-a456-426614174000'",
                SCCB.select("firstName").from("account").where(Filters.eq("id", uuid.toString())).build().query());
    }

    @Test
    @SuppressWarnings("deprecation")
    public void rawTimestampLiteralsAreUtcMillisInsideFourDigitYearsAndEpochMillisOutside() {
        final TimeZone defaultZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/Los_Angeles"));

        try {
            final long millis = 1700000000123L;
            final String utc = "'2023-11-14T22:13:20.123Z'";
            final Timestamp timestamp = new Timestamp(millis);
            timestamp.setNanos(123456789);
            final Calendar tokyo = Calendar.getInstance(TimeZone.getTimeZone("Asia/Tokyo"));
            tokyo.setTimeInMillis(millis);
            final Instant instant = Instant.ofEpochSecond(1700000000L, 123_456_789);
            final OffsetDateTime offset = instant.atOffset(ZoneOffset.ofHours(5));
            final LocalDateTime local = LocalDateTime.of(2023, 11, 14, 14, 13, 20, 123_456_789);
            final ZonedDateTime zoned = Instant.ofEpochSecond(1700000000L, 123_999_999).atZone(ZoneId.of("Asia/Tokyo"));
            final ZonedDateTime beforeEpoch = Instant.ofEpochSecond(-1L, 999_500_000).atZone(ZoneOffset.UTC);

            final Map<String, Object> dateProps = new LinkedHashMap<>();
            dateProps.put("id", 1);
            dateProps.put("ts", new Date(millis));
            final Map<String, Object> instantProps = new LinkedHashMap<>();
            instantProps.put("id", 1);
            instantProps.put("ts", instant);
            final Map<String, Object> localProps = new LinkedHashMap<>();
            localProps.put("id", 1);
            localProps.put("ts", local);

            assertAll(() -> assertEquals("INSERT INTO t (id, ts) VALUES (1, " + utc + ")", SCCB.insert(dateProps).into("t").build().query()),
                    () -> assertEquals("INSERT INTO t (id, ts) VALUES (1, " + utc + ")", SCCB.insert(instantProps).into("t").build().query()),
                    () -> assertEquals("INSERT INTO t (id, ts) VALUES (1, " + utc + ")", SCCB.insert(localProps).into("t").build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = " + utc, SCCB.select("id").from("t").where(Filters.eq("ts", timestamp)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = " + utc, SCCB.select("id").from("t").where(Filters.eq("ts", instant)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = " + utc, SCCB.select("id").from("t").where(Filters.eq("ts", offset)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = " + utc, SCCB.select("id").from("t").where(Filters.eq("ts", local)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = " + utc, SCCB.select("id").from("t").where(Filters.eq("ts", zoned)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = '1969-12-31T23:59:59.999Z'",
                            SCCB.select("id").from("t").where(Filters.eq("ts", beforeEpoch)).build().query()),
                    () -> assertEquals("UPDATE t SET ts = " + utc + " WHERE id = 1",
                            SCCB.update("t").set(N.asMap("ts", tokyo)).where(Filters.eq("id", 1)).build().query()),
                    () -> assertEquals("UPDATE t SET ts = " + utc + " WHERE id = 1",
                            SCCB.update("t").set(N.asMap("ts", offset)).where(Filters.eq("id", 1)).build().query()),
                    () -> assertEquals("UPDATE t SET ts = " + utc + " WHERE id = 1",
                            SCCB.update("t").set(N.asMap("ts", local)).where(Filters.eq("id", 1)).build().query()),
                    () -> assertEquals("DELETE FROM t WHERE id = 1 IF ts = " + utc,
                            SCCB.deleteFrom("t").where(Filters.eq("id", 1)).onlyIf(Filters.eq("ts", zoned)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts IN ('2023-11-14T22:13:20Z', " + utc + ")",
                            SCCB.select("id").from("t").where(Filters.in("ts", N.asList(new Date(1700000000000L), tokyo))).build().query()),
                    () -> assertEquals("BEGIN BATCH INSERT INTO t (id, ts) VALUES (1, " + utc + "); APPLY BATCH",
                            SCCB.batchInsert(N.asList(dateProps)).into("t").build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE d = '2023-11-14' AND tm = '14:13:20'",
                            SCCB.select("id")
                                    .from("t")
                                    .where(Filters.and(Filters.eq("d", new java.sql.Date(millis)), Filters.eq("tm", new java.sql.Time(millis))))
                                    .build()
                                    .query()),
                    () -> assertEquals(N.asList(instant, offset, local),
                            PSC.select("id")
                                    .from("t")
                                    .where(Filters.and(Filters.eq("a", instant), Filters.eq("b", offset), Filters.eq("c", local)))
                                    .build()
                                    .parameters()));

            final Instant lastIso = Instant.parse("9999-12-31T23:59:59.999Z");
            final Instant firstIso = Instant.parse("0001-01-01T00:00:00Z");
            final Instant year10000 = Instant.parse("+10000-01-01T00:00:00Z");
            final Instant yearMinus1 = Instant.parse("-0001-01-01T00:00:00Z");
            final Instant year0 = Instant.parse("0000-12-31T23:59:59.999Z");
            final Date date10000 = new Date(253402300800000L);
            final Calendar calMinus1 = Calendar.getInstance();
            calMinus1.setTimeInMillis(-62198755200000L);
            final ZonedDateTime zoned10000 = year10000.atZone(ZoneId.of("Asia/Tokyo"));
            final OffsetDateTime offsetMinus1 = yearMinus1.atOffset(ZoneOffset.ofHours(5));
            final LocalDateTime local10000 = LocalDateTime.of(9999, 12, 31, 16, 0);

            assertAll(
                    () -> assertEquals("SELECT id FROM t WHERE ts = '9999-12-31T23:59:59.999Z'",
                            SCCB.select("id").from("t").where(Filters.eq("ts", lastIso)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = '0001-01-01T00:00:00Z'",
                            SCCB.select("id").from("t").where(Filters.eq("ts", firstIso)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = '9999-12-31T23:59:59.999Z'",
                            SCCB.select("id").from("t").where(Filters.eq("ts", new Date(253402300799999L))).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = 253402300800000",
                            SCCB.select("id").from("t").where(Filters.eq("ts", year10000)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = -62198755200000",
                            SCCB.select("id").from("t").where(Filters.eq("ts", yearMinus1)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = -62135596800001",
                            SCCB.select("id").from("t").where(Filters.eq("ts", year0)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = 253402300800000",
                            SCCB.select("id").from("t").where(Filters.eq("ts", date10000)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = -62198755200000",
                            SCCB.select("id").from("t").where(Filters.eq("ts", calMinus1)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = 253402300800000",
                            SCCB.select("id").from("t").where(Filters.eq("ts", zoned10000)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = -62198755200000",
                            SCCB.select("id").from("t").where(Filters.eq("ts", offsetMinus1)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts = 253402300800000",
                            SCCB.select("id").from("t").where(Filters.eq("ts", local10000)).build().query()),
                    () -> assertEquals("SELECT id FROM t WHERE ts IN (253402300800000, '9999-12-31T23:59:59.999Z', -62198755200000)",
                            SCCB.select("id").from("t").where(Filters.in("ts", N.asList(zoned10000, lastIso, calMinus1))).build().query()),
                    () -> assertThrows(IllegalArgumentException.class, () -> SCCB.select("id").from("t").where(Filters.eq("ts", Instant.MAX)).build()),
                    () -> assertThrows(IllegalArgumentException.class, () -> SCCB.select("id").from("t").where(Filters.eq("ts", Instant.MIN)).build()),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> SCCB.select("id")
                                    .from("t")
                                    .where(Filters.eq("ts", ZonedDateTime.of(999_999_999, 12, 31, 0, 0, 0, 0, ZoneOffset.UTC)))
                                    .build()));
        } finally {
            TimeZone.setDefault(defaultZone);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void rawLocalTimeBlobInetDurationAndNonFiniteNumberLiterals() throws Exception {
        assertAll(
                () -> assertEquals("UPDATE t SET opens_at = '09:00:00' WHERE id = 1",
                        SCCB.update("t").set("opensAt", LocalTime.of(9, 0)).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE at IN ('00:00:00', '23:59:00')",
                        SCCB.select("id").from("t").where(Filters.in("at", N.asList(LocalTime.MIDNIGHT, LocalTime.of(23, 59)))).build().query()),
                () -> assertEquals("INSERT INTO t (id, at) VALUES (1, '12:00:00')",
                        SCCB.insert(N.asMap("id", 1, "at", LocalTime.NOON)).into("t").build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (at) VALUES ('08:00:00'); APPLY BATCH",
                        SCCB.batchInsert(N.asList(N.asMap("at", LocalTime.of(8, 0)))).into("t").build().query()),
                () -> assertEquals("UPDATE t SET AT = '07:15:00' WHERE ID = 1", ACCB.update("t")
                        .set("at", LocalTime.of(7, 15))
                        .where(Filters.eq("id", 1))
                        .build()
                        .query()),
                () -> assertEquals("INSERT INTO t (a, b, c, d) VALUES ('09:30:05', '09:30:00.000001', '09:00:00.500', '12:00:00')",
                        SCCB.insert(N.asMap("a", LocalTime.of(9, 30, 5), "b", LocalTime.of(9, 30, 0, 1000), "c", LocalTime.of(9, 0, 0, 500_000_000), "d",
                                java.sql.Time.valueOf("12:00:00"))).into("t").build().query()),
                () -> {
                    final SP sp = PSC.update("t").set("at", LocalTime.of(9, 0)).where(Filters.eq("id", 1)).build();
                    assertEquals("UPDATE t SET at = ? WHERE id = ?", sp.query());
                    assertEquals(N.asList(LocalTime.of(9, 0), 1), sp.parameters());
                });

        final byte[] backing = { 1, 2, 3, 4, 5, 6 };
        final ByteBuffer slice = ByteBuffer.wrap(backing, 2, 3).slice();
        slice.position(1);
        final ByteBuffer readOnly = ByteBuffer.wrap(backing, 1, 4).slice().asReadOnlyBuffer();
        readOnly.position(1).limit(3);
        final byte[] bytes = { 1, 2, (byte) 0xff };
        final ByteBuffer heap = ByteBuffer.wrap(new byte[] { 9, 8, 7, 6 });
        heap.position(1);
        final ByteBuffer direct = ByteBuffer.allocateDirect(2).put(new byte[] { 0x10, (byte) 0xab }).flip();
        final ByteBuffer readOnlySlice = ByteBuffer.wrap(new byte[] { 5, 6, 7 }, 1, 2).slice().asReadOnlyBuffer();
        final InetAddress v4 = InetAddress.getByName("127.0.0.1");
        final InetAddress v6 = InetAddress.getByName("::1");
        final Map<String, Object> blobProps = new LinkedHashMap<>();
        blobProps.put("id", 1);
        blobProps.put("b", bytes);
        blobProps.put("ip", v4);
        final Map<String, Object> blobSet = new LinkedHashMap<>();
        blobSet.put("b", new byte[0]);
        blobSet.put("ip", v6);

        assertAll(() -> assertEquals("SELECT id FROM t WHERE b = 0x0405", SCCB.select("id").from("t").where(Filters.eq("b", slice)).build().query()),
                () -> assertEquals(1, slice.position()), () -> assertEquals(3, slice.limit()),
                () -> assertEquals("SELECT id FROM t WHERE b = 0x0304", SCCB.select("id").from("t").where(Filters.eq("b", readOnly)).build().query()),
                () -> assertEquals(1, readOnly.position()), () -> assertEquals(3, readOnly.limit()),
                () -> assertEquals("INSERT INTO t (id, b, ip) VALUES (1, 0x0102ff, '127.0.0.1')", SCCB.insert(blobProps).into("t").build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (id, b, ip) VALUES (1, 0x0102ff, '127.0.0.1'); APPLY BATCH",
                        SCCB.batchInsert(N.asList(blobProps)).into("t").build().query()),
                () -> assertEquals("UPDATE t SET b = 0x, ip = '0:0:0:0:0:0:0:1' WHERE id = 1",
                        SCCB.update("t").set(blobSet).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE b = 0x080706", SCCB.select("id").from("t").where(Filters.eq("b", heap)).build().query()),
                () -> assertEquals(1, heap.position()),
                () -> assertEquals("SELECT id FROM t WHERE b IN (0x10ab, 0x0607)",
                        SCCB.select("id").from("t").where(Filters.in("b", N.asList(direct, readOnlySlice))).build().query()),
                () -> assertEquals("DELETE FROM t WHERE id = 1 IF ip = '0:0:0:0:0:0:0:1'",
                        SCCB.deleteFrom("t").where(Filters.eq("id", 1)).onlyIf(Filters.eq("ip", v6)).build().query()),
                () -> assertTrue(ACCB.select("id")
                        .from("t")
                        .where(Filters.and(Filters.eq("b", bytes), Filters.eq("ip", v4)))
                        .build()
                        .query()
                        .endsWith(" = 0x0102ff AND IP = '127.0.0.1'")),
                () -> assertTrue(LCCB.select("id").from("t").where(Filters.eq("b", ByteBuffer.allocate(0))).build().query().endsWith(" = 0x")), () -> {
                    final SP sp = PSC.select("id").from("t").where(Filters.and(Filters.eq("b", bytes), Filters.eq("c", heap), Filters.eq("ip", v4))).build();
                    assertEquals("SELECT id FROM t WHERE b = ? AND c = ? AND ip = ?", sp.query());
                    assertArrayEquals(bytes, (byte[]) sp.parameters().get(0));
                    assertSame(heap, sp.parameters().get(1));
                    assertSame(v4, sp.parameters().get(2));
                });

        final byte[] linkLocal = InetAddress.getByName("fe80::1").getAddress();
        final InetAddress numericScope = Inet6Address.getByAddress(null, linkLocal, 1);
        assertEquals("fe80:0:0:0:0:0:0:1%1", numericScope.getHostAddress());
        assertEquals("SELECT id FROM t WHERE ip = 'fe80:0:0:0:0:0:0:1'", SCCB.select("id").from("t").where(Filters.eq("ip", numericScope)).build().query());
        for (final NetworkInterface ni : Collections.list(NetworkInterface.getNetworkInterfaces())) {
            try {
                final InetAddress named = Inet6Address.getByAddress(null, linkLocal, ni);
                assertTrue(named.getHostAddress().contains("%"), named.getHostAddress());
                assertEquals("SELECT id FROM t WHERE ip = 'fe80:0:0:0:0:0:0:1'", SCCB.select("id").from("t").where(Filters.eq("ip", named)).build().query());
                break;
            } catch (final UnknownHostException ignored) {
                // Interface has no link-local IPv6 address.
            }
        }

        final CqlDuration v4Dur = CqlDuration.from("1h30m");
        final CqlDuration negativeDur = CqlDuration.newInstance(-14, -3, -5_000_000_123L);
        final CqlDuration zeroDur = CqlDuration.newInstance(0, 0, 0);
        final Duration v3Dur = Duration.from("2d4h");
        final Duration v3Zero = Duration.newInstance(0, 0, 0);
        final Map<String, Object> durProps = new LinkedHashMap<>();
        durProps.put("id", 1);
        durProps.put("d", v4Dur);

        assertAll(() -> assertEquals("UPDATE t SET d = 1h30m WHERE id = 1", SCCB.update("t").set("d", v4Dur).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE t SET d = -1y2mo3d5s123ns WHERE id = 1",
                        SCCB.update("t").set("d", negativeDur).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE t SET d = 0s WHERE id = 1", SCCB.update("t").set("d", zeroDur).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE t SET d = 2d4h WHERE id = 1", SCCB.update("t").set("d", v3Dur).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE t SET d = 0s WHERE id = 1", SCCB.update("t").set("d", v3Zero).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("INSERT INTO t (id, d) VALUES (1, 1h30m)", SCCB.insert(durProps).into("t").build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (id, d) VALUES (1, 1h30m); APPLY BATCH",
                        SCCB.batchInsert(N.asList(durProps)).into("t").build().query()),
                () -> assertEquals("DELETE FROM t WHERE id = 1 IF d = 1h30m",
                        SCCB.deleteFrom("t").where(Filters.eq("id", 1)).onlyIf(Filters.eq("d", v4Dur)).build().query()),
                () -> assertTrue(ACCB.update("t").set("d", v3Dur).where(Filters.eq("id", 1)).build().query().contains(" = 2d4h ")),
                () -> assertSame(v4Dur, PSC.update("t").set("d", v4Dur).where(Filters.eq("id", 1)).build().parameters().get(0)));

        final DoubleAdder adder = new DoubleAdder();
        adder.add(Double.POSITIVE_INFINITY);
        final DoubleAccumulator accumulator = new DoubleAccumulator(Double::sum, Double.NaN);

        assertAll(() -> assertEquals("INSERT INTO t (x) VALUES (NaN)", SCCB.insert(N.asMap("x", Double.NaN)).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (x) VALUES (Infinity)", SCCB.insert(N.asMap("x", Double.POSITIVE_INFINITY)).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (x) VALUES (-Infinity)", SCCB.insert(N.asMap("x", Double.NEGATIVE_INFINITY)).into("t").build().query()),
                () -> assertEquals("UPDATE t SET X = NaN, Y = -Infinity WHERE K = 1",
                        ACCB.update("t").set(N.asMap("x", Float.NaN, "y", Float.NEGATIVE_INFINITY)).where(Filters.eq("k", 1)).build().query()),
                () -> assertEquals("SELECT k FROM t WHERE x = Infinity",
                        LCCB.select("k").from("t").where(Filters.eq("x", Float.POSITIVE_INFINITY)).build().query()),
                () -> assertEquals("SELECT k FROM t WHERE x IN (NaN, -Infinity, 1)",
                        SCCB.select("k").from("t").where(Filters.in("x", N.asList(Double.NaN, Double.NEGATIVE_INFINITY, 1))).build().query()),
                () -> assertEquals("UPDATE t SET y = 1 WHERE k = 1 IF x = NaN",
                        SCCB.update("t").set(N.asMap("y", 1)).where(Filters.eq("k", 1)).onlyIf(Filters.eq("x", Double.NaN)).build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO t (x) VALUES (NaN); INSERT INTO t (x) VALUES (2.5); APPLY BATCH",
                        SCCB.batchInsert(N.asList(N.asMap("x", Double.NaN), N.asMap("x", 2.5))).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (x) VALUES (NaN)", SCCB.insert(N.asMap("x", MutableDouble.of(Double.NaN))).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (x) VALUES (-Infinity)",
                        SCCB.insert(N.asMap("x", MutableFloat.of(Float.NEGATIVE_INFINITY))).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (x) VALUES (Infinity)", SCCB.insert(N.asMap("x", adder)).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (x) VALUES (NaN)", SCCB.insert(N.asMap("x", accumulator)).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (x) VALUES (Infinity)",
                        SCCB.insert(N.asMap("x", new AtomicDouble(Double.POSITIVE_INFINITY))).into("t").build().query()),
                () -> assertEquals("INSERT INTO t (x) VALUES (7)", SCCB.insert(Map.of("x", new AtomicInteger(7))).into("t").build().query()),
                () -> assertEquals("UPDATE items SET score = NaN",
                        SCCB.update("items").set(N.asMap("score", (Object) new TestNumber("NaN", Double.NaN))).build().query()),
                () -> assertEquals("UPDATE items SET n = 42", SCCB.update("items").set(N.asMap("n", (Object) Integer.valueOf(42))).build().query()),
                () -> assertEquals("UPDATE items SET n = 7", SCCB.update("items").set(N.asMap("n", (Object) BigInteger.valueOf(7))).build().query()),
                () -> assertEquals("UPDATE items SET n = 2.5", SCCB.update("items").set(N.asMap("n", (Object) new BigDecimal("2.5"))).build().query()),
                () -> assertEquals("UPDATE items SET score = 2.5",
                        SCCB.update("items").set(N.asMap("score", (Object) new TestNumber("2.5", 2.5d))).build().query()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> SCCB.update("items").set(N.asMap("score", (Object) new TestNumber("NaN", 1.0d))).build()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> SCCB.update("items").set(N.asMap("score", (Object) new TestNumber("Infinity", 1.0d))).build()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> SCCB.update("items").set(N.asMap("score", (Object) new TestNumber("-Infinity", -1.0d))).build()),
                () -> assertEquals("INSERT INTO t (a, b, c) VALUES (1.5, -0.0, 1E+400)",
                        SCCB.insert(N.asMap("a", 1.5, "b", -0.0, "c", new BigDecimal("1e400"))).into("t").build().query()),
                () -> assertTrue(Double.isNaN((Double) PSC.insert(N.asMap("x", Double.NaN)).into("t").build().parameters().get(0))));
    }

    // ---- Reserved CQL keyword quoting ----

    @Test
    @SuppressWarnings("deprecation")
    public void reservedCqlKeywordTableAndColumnNamesAreQuotedAcrossAllStatements() {
        final Order order = new Order();
        order.setId(1);
        order.setDesc("d");
        order.setGroup("g");
        order.setTok("t");

        assertAll(
                () -> assertEquals("SELECT id AS \"id\", \"desc\" AS \"desc\", group AS \"group\", \"token\" AS \"tok\" FROM \"order\"",
                        PSC.selectFrom(Order.class).build().query()),
                () -> assertEquals("SELECT id AS \"id\", desc AS \"desc\", group AS \"group\", token AS \"tok\" FROM order",
                        com.landawn.abacus.query.Dsl.PSC.selectFrom(Order.class).build().query()),
                () -> assertEquals("SELECT id AS \"id\", \"desc\" AS \"desc\", group AS \"group\", \"token\" AS \"tok\" FROM \"order\"",
                        PSC.selectFrom(Order.class).build().query()),
                () -> assertEquals("SELECT ID AS \"id\", \"desc\" AS \"desc\", GROUP AS \"group\", \"token\" AS \"tok\" FROM \"order\" WHERE \"desc\" = ?",
                        PAC.selectFrom(Order.class).where(Filters.eq("desc", 1)).build().query()),
                () -> assertEquals("SELECT id, \"desc\", group, \"token\" FROM \"order\" WHERE \"token\" = ? ORDER BY \"desc\" DESC",
                        PSB.selectFrom(Order.class).where(Filters.eq("tok", 1)).orderBy("desc", SortDirection.DESC).build().query()),
                () -> assertEquals("INSERT INTO \"order\" (id, \"desc\", group, \"token\") VALUES (?, ?, ?, ?)", PSC.insertInto(Order.class).build().query()),
                () -> assertEquals("INSERT INTO \"order\" (id, \"desc\", group, \"token\") VALUES (?, ?, ?, ?)",
                        ParsedCql.parse(NSC.insert(order).into(Order.class).build().query()).parameterizedCql()),
                () -> assertEquals("UPDATE \"order\" SET \"desc\" = ?, group = ?, \"token\" = ? WHERE id = ? IF \"desc\" = ?",
                        PSC.update(Order.class).where(Filters.eq("id", 1)).onlyIf(Filters.eq("desc", "x")).build().query()),
                () -> assertEquals("DELETE FROM \"order\" WHERE \"desc\" = ?", PSC.deleteFrom(Order.class).where(Filters.eq("desc", 1)).build().query()),
                () -> assertEquals("DELETE \"desc\" FROM \"order\" WHERE id = ?",
                        PSC.delete("desc").from(Order.class).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("BEGIN BATCH INSERT INTO \"order\" (id, \"desc\", group, \"token\") VALUES (1, 'd', 'g', 't'); APPLY BATCH",
                        SCCB.batchInsert(N.asList(order)).into(Order.class).build().query()),
                () -> assertEquals("SELECT count(*) FROM \"order\" WHERE \"desc\" IN (?, ?)",
                        PSC.count(Order.class).where(Filters.in("desc", N.asList(1, 2))).build().query()),
                () -> assertEquals(
                        "SELECT \"desc\", token(id), a.\"desc\" AS \"a.desc\" FROM \"select\" WHERE \"limit\" IN (?, ?) AND token(id) > ? ORDER BY \"desc\" DESC",
                        PSC.select("desc", "token(id)", "a.desc")
                                .from("select")
                                .where(Filters.and(Filters.in("limit", N.asList(1, 2)), Filters.gt("token(id)", 3)))
                                .orderBy("desc", SortDirection.DESC)
                                .build()
                                .query()),
                () -> assertEquals("UPDATE \"order\" SET \"desc\" = ? WHERE ID = ? IF \"token\" = ?",
                        PAC.update("ORDER").set("DESC").where(Filters.eq("id", 1)).onlyIf(Filters.eq("Token", 2)).build().query()),
                () -> assertEquals("UPDATE t SET \"desc\" = ?, descx = ? WHERE \"by\" = ?",
                        PSB.update("t").set(List.of("Desc", "descx")).where(Filters.eq("BY", 1)).build().query()),
                () -> assertEquals("SELECT \"desc\" FROM ks.\"order\"", PSB.select("Desc").from("ks.order").build().query()),
                () -> assertEquals("SELECT \"add\", \"and\", \"asc\", adc, a_c, a2c FROM \"columnfamily\".\"by\"",
                        PSB.select("ADD", "AnD", "asc", "adc", "a_c", "a2c").from("ColumnFamily.BY").build().query()),
                () -> assertEquals("INSERT INTO ks.\"order\" (\"desc\", group) VALUES (?, ?)",
                        ParsedCql.parse(NSC.insert("desc", "group").into("ks.\"order\"").build().query()).parameterizedCql()),
                () -> assertEquals("DELETE FROM \"from\" WHERE \"where\" = ?", PSC.deleteFrom("from").where(Filters.eq("where", 1)).build().query()),
                () -> assertEquals("SELECT id FROM t GROUP BY \"desc\" ORDER BY \"limit\"",
                        PLC.select("id").from("t").groupBy("desc").orderBy("limit").build().query()),
                () -> assertEquals("SELECT \"desc\" AS d FROM t", PSC.select("desc AS d").from("t").build().query()),
                () -> assertEquals("\"order\" = ? AND value = ?",
                        PSC.renderCondition(Filters.and(Filters.eq("order", 1), Filters.eq("value", 2)), null).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE desc = 1", PSC.select("id").from("t").where(Filters.expr("desc = 1")).build().query()),
                () -> assertEquals("SELECT writetime(desc), id AS desc FROM t", PSC.select("writetime(desc)", "id AS desc").from("t").build().query()),
                () -> assertEquals("SELECT group, value, key, ttl, \"desc\", \"Order\", NULL, nan FROM \"select\"",
                        PSC.select("group", "value", "key", "ttl", "\"desc\"", "\"Order\"", "NULL", "nan").from("\"select\"").build().query()),
                () -> assertEquals("SELECT desc + 1, count(*), * FROM t", PSC.select("desc + 1", "count(*)", "*").from("t").build().query()),
                () -> assertEquals(
                        "SELECT id AS \"id\", \"desc\" AS \"desc\", group AS \"group\", \"token\" AS \"tok\" FROM \"order\" WHERE \"desc\" = ? ORDER BY desc",
                        PSC.selectFrom(Order.class).append(Criteria.builder().where(Filters.eq("desc", 1)).orderBy("desc").build()).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE descx = ? ORDER BY desc_x",
                        PSC.select("id").from("t").where(Filters.eq("descx", 1)).orderBy("desc_x").build().query()),
                () -> assertEquals("SELECT id AS \"id\", \"desc\" AS \"desc\", group AS \"group\" FROM \"order\" WHERE \"desc\" = ?",
                        PSC.selectFrom(QuotedKeywordOrder.class).where(Filters.eq("desc", "x")).build().query()),
                () -> assertEquals("SELECT ID AS \"id\", \"desc\" AS \"desc\", GROUP AS \"group\" FROM \"order\" WHERE \"desc\" = ?",
                        PAC.selectFrom(QuotedKeywordOrder.class).where(Filters.eq("desc", "x")).build().query()),
                () -> assertEquals("INSERT INTO \"order\" (id, \"desc\", group) VALUES (?, ?, ?)", PSC.insertInto(QuotedKeywordOrder.class).build().query()),
                () -> assertEquals("UPDATE \"order\" SET \"desc\" = ?, group = ? WHERE id = ?",
                        PSC.update(QuotedKeywordOrder.class).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE \"order\" SET \"desc\" = ? WHERE id = ? IF \"desc\" = ?",
                        PSC.update("\"order\"").set("\"desc\"").where(Filters.eq("id", 1)).onlyIf(Filters.eq("\"desc\"", "y")).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE \"order\".\"x\" = ? AND \"Order\".\"desc\" = ?",
                        PSB.select("id").from("t").where(Filters.and(Filters.eq("order.\"x\"", 1), Filters.eq("\"Order\".desc", 2))).build().query()),
                () -> assertEquals("UPDATE t SET \"order\".\"x\" = ? WHERE \"a\"\"b\".\"limit\" = ?",
                        PSC.update("t").set("order.\"x\"").where(Filters.eq("\"a\"\"b\".limit", 1)).build().query()),
                () -> assertEquals("SELECT \"Order\".\"desc\" AS \"\"\"Order\"\".desc\" FROM t", PSC.select("\"Order\".desc").from("t").build().query()),
                () -> assertEquals("SELECT id AS \"id\", \"Addr\".\"desc\" AS \"d\" FROM quoted_udt_field WHERE \"Addr\".\"desc\" = ?",
                        PSC.selectFrom(QuotedUdtField.class).where(Filters.eq("d", 1)).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE \"desc\".x = ? AND \"Order\".value = ? AND \"order\" = ?",
                        PSB.select("id")
                                .from("t")
                                .where(Filters.and(Filters.eq("\"desc\".x", 1), Filters.eq("\"Order\".value", 2), Filters.eq("\"order\"", 3)))
                                .build()
                                .query()));

        // Reserved by the DataStax driver's list only. The quoted name is the lower-case one, which the unquoted name denotes in any case.
        assertAll(
                () -> assertEquals("SELECT \"default\", \"mbean\", \"mbeans\", \"replace\", \"unset\" AS \"Unset\" FROM \"replace\".\"default\"",
                        PSC.select("default", "mbean", "mbeans", "replace", "Unset").from("Replace.default").build().query()),
                () -> assertEquals("SELECT id AS \"id\", \"default\" AS \"fallback\", \"Default\" AS \"exact\" FROM driver_keyword WHERE \"default\" = ?",
                        PSC.selectFrom(DriverKeyword.class).where(Filters.eq("fallback", 1)).build().query()),
                () -> assertEquals("UPDATE DRIVER_KEYWORD SET \"default\" = ?, \"Default\" = ? WHERE ID = ? IF \"unset\" = ?",
                        PAC.update(DriverKeyword.class)
                                .set(List.of("fallback", "exact"))
                                .where(Filters.eq("id", 1))
                                .onlyIf(Filters.eq("Unset", 2))
                                .build()
                                .query()),
                () -> assertEquals("SELECT replace(first_name, 'default'), defaults, un_set FROM t WHERE default = 1",
                        PSB.select("replace(first_name, 'default')", "defaults", "un_set").from("t").where("default = 1").build().query()));

        final String namedKeyword = NSC.update("t").set("desc").where(Filters.eq("order", 1)).build().query();
        assertEquals("UPDATE t SET \"desc\" = :desc WHERE \"order\" = :order", namedKeyword);
        assertEquals("UPDATE t SET \"desc\" = ? WHERE \"order\" = ?", ParsedCql.parse(namedKeyword).parameterizedCql());
    }

    // ---- Registered primary keys & exclusion sets ----

    @Test
    public void registeredPrimaryKeysAreExcludedAcrossAllWriteOverloadsAndLateRegistration() {
        CassandraExecutorBase.registerKeys(RegKeyUser.class, N.asList("userId", "tenantId"));
        try {
            final Condition key = Filters.and(Filters.eq("userId", "u"), Filters.eq("tenantId", "t"));
            final RegKeyUser user = new RegKeyUser();
            user.setUserId("u");
            user.setTenantId("t");
            user.setName("n");
            user.setScore(3);

            assertAll(
                    () -> assertEquals("UPDATE reg_key_user SET name = ?, score = ? WHERE user_id = ? AND tenant_id = ?",
                            PSC.update(RegKeyUser.class).where(key).build().query()),
                    () -> assertEquals("UPDATE reg_key_user SET name = ? WHERE user_id = ? AND tenant_id = ?",
                            PSC.update(RegKeyUser.class, N.asSet("score")).where(key).build().query()),
                    () -> assertEquals("UPDATE reg_key_user SET name = :name, score = :score WHERE user_id = :userId AND tenant_id = :tenantId",
                            NSC.update(RegKeyUser.class).where(key).build().query()),
                    () -> assertEquals("UPDATE reg_key_user SET name = ?, score = ? WHERE user_id = 'u' AND tenant_id = 't'",
                            SCCB.update(RegKeyUser.class).where(key).build().query()),
                    () -> assertEquals("UPDATE reg_key_user USING TTL 5 SET name = :name, score = :score WHERE user_id = :userId AND tenant_id = :tenantId",
                            NSC.update(RegKeyUser.class).usingTTL(5).where(key).build().query()),
                    () -> assertEquals("UPDATE reg_key_user SET name = ?, score = ? WHERE user_id = ? AND tenant_id = ?",
                            PSC.update("reg_key_user").set(RegKeyUser.class).where(key).build().query()),
                    () -> assertEquals("UPDATE reg_key_user SET score = ? WHERE user_id = ? AND tenant_id = ?",
                            PSC.update("reg_key_user").set(RegKeyUser.class, N.asSet("name")).where(key).build().query()),
                    () -> {
                        final SP sp = PSC.update("reg_key_user").set(user).where(key).build();
                        assertEquals("UPDATE reg_key_user SET name = ?, score = ? WHERE user_id = ? AND tenant_id = ?", sp.query());
                        assertEquals(N.asList("n", 3, "u", "t"), sp.parameters());
                    }, () -> {
                        final SP sp = PSC.update("reg_key_user").set(user, N.asSet("score")).where(key).build();
                        assertEquals("UPDATE reg_key_user SET name = ? WHERE user_id = ? AND tenant_id = ?", sp.query());
                        assertEquals(N.asList("n", "u", "t"), sp.parameters());
                    },
                    () -> assertEquals("DELETE name, score FROM reg_key_user WHERE user_id = ? AND tenant_id = ?",
                            PSC.delete(RegKeyUser.class).from(RegKeyUser.class).where(key).build().query()),
                    () -> assertEquals("DELETE name FROM reg_key_user WHERE user_id = :userId AND tenant_id = :tenantId",
                            NSC.delete(RegKeyUser.class, N.asSet("score")).from(RegKeyUser.class).where(key).build().query()),
                    () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("reg_key_user").set(RegKeyUser.class, N.asSet("name", "score"))),
                    () -> assertEquals("INSERT INTO reg_key_user (user_id, tenant_id, name, score) VALUES (?, ?, ?, ?)",
                            PSC.insertInto(RegKeyUser.class).build().query()),
                    () -> assertEquals("SELECT user_id AS \"userId\", tenant_id AS \"tenantId\", name AS \"name\", score AS \"score\" FROM reg_key_user",
                            PSC.selectFrom(RegKeyUser.class).build().query()));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(RegKeyUser.class);
        }

        try {
            assertEquals("UPDATE late_key_user SET user_id = ?, name = ? WHERE user_id = ?",
                    PSC.update(LateKeyUser.class).where(Filters.eq("userId", "u")).build().query());

            CassandraExecutorBase.registerKeys(LateKeyUser.class, N.asList("userId"));

            assertEquals("UPDATE late_key_user SET name = ? WHERE user_id = ?", PSC.update(LateKeyUser.class).where(Filters.eq("userId", "u")).build().query());
            assertEquals("UPDATE late_key_user USING TTL 3 SET name = :name WHERE user_id = :userId",
                    NSC.update(LateKeyUser.class).usingTTL(3).where(Filters.eq("userId", "u")).build().query());
            assertEquals("DELETE name FROM late_key_user WHERE user_id = ?",
                    PSC.delete(LateKeyUser.class).from(LateKeyUser.class).where(Filters.eq("userId", "u")).build().query());
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(LateKeyUser.class);
        }

        try {
            CassandraExecutorBase.entityKeyNamesMap.put(UpperUrlFieldEntity.class, Tuple.of(ImmutableList.of("url"), ImmutableSet.of("url")));
            assertAll(() -> assertEquals(List.of("url", "URL"), CassandraExecutorBase.canonicalKeyPropNames(UpperUrlFieldEntity.class)),
                    () -> assertEquals("UPDATE upper_url_field_entity SET label = ? WHERE url = ?",
                            PSC.update(UpperUrlFieldEntity.class).where(Filters.eq("url", "u1")).build().query()),
                    () -> assertEquals("DELETE label FROM t WHERE url = ?",
                            PSC.delete(UpperUrlFieldEntity.class).from("t").where(Filters.eq("url", "u1")).build().query()));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(UpperUrlFieldEntity.class);
        }
    }

    @Test
    @SuppressWarnings({ "rawtypes", "unchecked" })
    public void exclusionSetsHonorCustomMembershipAndTolerateRejectingComparators() {
        final Supplier<TreeSet<String>> ci = () -> {
            final TreeSet<String> set = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            set.add("FIRSTNAME");
            return set;
        };
        final Set<String> caseInsensitive = ci.get();
        final Set<String> backedByMap = Collections.newSetFromMap(new TreeMap<>(String.CASE_INSENSITIVE_ORDER));
        backedByMap.add("FIRSTNAME");
        final List<Set<String>> views = N.asList(caseInsensitive, Collections.unmodifiableSet(ci.get()), Collections.synchronizedSet(ci.get()),
                ImmutableSet.wrap(ci.get()), backedByMap);

        final KeyedUser user = new KeyedUser();
        user.setId(1);
        user.setFirstName("f");
        user.setLastName("l");

        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", 1);
        row.put("firstName", "f");
        row.put("lastName", "l");

        final List<Executable> checks = new ArrayList<>();
        for (final Set<String> view : views) {
            checks.add(() -> assertEquals("UPDATE t SET last_name = ? WHERE id = ?",
                    PSC.update("t").set(KeyedUser.class, view).where(Filters.eq("id", 1)).build().query(), view.getClass().getName()));
            checks.add(() -> {
                final SP sp = PSC.update("t").set(user, view).where(Filters.eq("id", 1)).build();
                assertEquals("UPDATE t SET last_name = ? WHERE id = ?", sp.query(), view.getClass().getName());
                assertEquals(N.asList("l", 1), sp.parameters());
            });
            checks.add(() -> assertEquals(N.asList("FIRSTNAME"), new ArrayList<>(view), view.getClass().getName()));
        }

        checks.add(() -> {
            final SP sp = PSC.insert(row, caseInsensitive).into("t").build();
            assertEquals("INSERT INTO t (id, last_name) VALUES (?, ?)", sp.query());
            assertEquals(N.asList(1, "l"), sp.parameters());
        });
        checks.add(() -> {
            final SP sp = PSC.update("t").set(row, caseInsensitive).where(Filters.eq("id", 1)).build();
            assertEquals("UPDATE t SET id = ?, last_name = ? WHERE id = ?", sp.query());
            assertEquals(N.asList(1, "l", 1), sp.parameters());
        });
        checks.add(() -> assertEquals("SELECT id AS \"id\", last_name AS \"lastName\" FROM keyed_user",
                PSC.selectFrom(KeyedUser.class, caseInsensitive).build().query()));
        checks.add(
                () -> assertEquals("INSERT INTO keyed_user (id, last_name) VALUES (?, ?)", PSC.insertInto(KeyedUser.class, caseInsensitive).build().query()));
        checks.add(() -> assertEquals("INSERT INTO t (id, last_name) VALUES (?, ?)", PSC.insert(user, caseInsensitive).into("t").build().query()));
        checks.add(() -> assertEquals("UPDATE keyed_user SET last_name = ? WHERE id = ?",
                PSC.update(KeyedUser.class, caseInsensitive).where(Filters.eq("id", 1)).build().query()));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(N.asMap("firstName", "f"), caseInsensitive)));
        checks.add(() -> assertEquals("No properties remain after exclusions are applied",
                assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(N.asMap("firstName", "f"), caseInsensitive)).getMessage()));
        checks.add(() -> assertEquals("UPDATE t SET first_name = ?, last_name = ? WHERE id = ?",
                PSC.update("t").set(KeyedUser.class, new HashSet<>(N.asList("FIRSTNAME"))).where(Filters.eq("id", 1)).build().query()));
        checks.add(() -> assertEquals("UPDATE t SET first_name = ?, last_name = ? WHERE id = ?",
                PSC.update("t").set(KeyedUser.class, (Set<String>) null).where(Filters.eq("id", 1)).build().query()));
        checks.add(() -> assertEquals("UPDATE t SET last_name = ? WHERE id = ?",
                PSC.update("t").set(user, Set.of("firstName", "nope")).where(Filters.eq("id", 1)).build().query()));

        final Set<String> withNull = new HashSet<>();
        withNull.add(null);
        withNull.add("lastName");
        checks.add(() -> assertEquals("UPDATE t SET first_name = ? WHERE id = ?",
                PSC.update("t").set(KeyedUser.class, withNull).where(Filters.eq("id", 1)).build().query()));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(KeyedUser.class, Set.of("firstName", "lastName"))));

        final Set<String> largerCi = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        largerCi.addAll(N.asList("LASTNAME", "a", "b", "c", "d", "e", "ID"));
        checks.add(() -> assertEquals("DELETE last_name FROM t WHERE id = ?",
                PSC.delete(KeyedUser.class, caseInsensitive).from("t").where(Filters.eq("id", 1)).build().query()));
        checks.add(() -> assertEquals("DELETE first_name FROM t WHERE id = ?",
                PSC.delete(KeyedUser.class, largerCi).from("t").where(Filters.eq("id", 1)).build().query()));
        checks.add(() -> assertEquals("DELETE first_name FROM t WHERE id = ?",
                PSC.delete(KeyedUser.class, new HashSet<>(N.asList("lastName", "x1", "x2", "x3", "x4", "FIRSTNAME")))
                        .from("t")
                        .where(Filters.eq("id", 1))
                        .build()
                        .query()));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> PSC.delete(KeyedUser.class, Set.of("firstName", "lastName"))));

        final Map<String, Object> nullKey = new LinkedHashMap<>();
        nullKey.put(null, 1);
        nullKey.put("a", 2);
        nullKey.put("b", 3);
        final Set<String> nullAndB = new HashSet<>();
        nullAndB.add(null);
        nullAndB.add("b");
        final Map<String, Object> intKey = new LinkedHashMap();
        ((Map) intKey).put(7, "x");
        intKey.put("a", 2);
        final Set<String> seven = new HashSet(N.asList(7));

        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(nullKey, nullAndB)));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(nullKey, Set.of("a"))));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(intKey, seven)));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(nullKey, nullAndB)));
        checks.add(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(intKey, caseInsensitive)));
        checks.add(() -> assertThrows(IllegalStateException.class, () -> PSC.select("a").from("t").set(intKey, seven)));

        final Set<String> intTree = (Set) new TreeSet<>(N.asList(7));
        final Set<Object> npeTree = new TreeSet<>(Comparator.comparing((final Object o) -> o instanceof Integer ? (Integer) o : null));
        npeTree.add(7);
        final Set<String> throwingSet = new AbstractSet<>() {
            @Override
            public boolean contains(final Object o) {
                throw new NullPointerException("no lookups");
            }

            @Override
            public Iterator<String> iterator() {
                return Collections.singleton("x").iterator();
            }

            @Override
            public int size() {
                return 1;
            }
        };

        for (final Set<String> rejecting : List.of(intTree, (Set) npeTree, throwingSet)) {
            checks.add(() -> assertEquals("SELECT id AS \"id\", first_name AS \"firstName\", last_name AS \"lastName\" FROM keyed_user",
                    PSC.selectFrom(KeyedUser.class, rejecting).build().query()));
            checks.add(() -> assertEquals("INSERT INTO keyed_user (id, first_name, last_name) VALUES (?, ?, ?)",
                    PSC.insertInto(KeyedUser.class, rejecting).build().query()));
            checks.add(() -> assertEquals("UPDATE keyed_user SET first_name = ?, last_name = ? WHERE id = ?",
                    PSC.update(KeyedUser.class, rejecting).where(Filters.eq("id", 1)).build().query()));
            checks.add(() -> assertEquals("UPDATE t SET first_name = ?, last_name = ? WHERE id = ?",
                    PSC.update("t").set(KeyedUser.class, rejecting).where(Filters.eq("id", 1)).build().query()));
            checks.add(() -> assertEquals("UPDATE t SET first_name = ?, last_name = ? WHERE id = ?",
                    PSC.update("t").set(user, rejecting).where(Filters.eq("id", 1)).build().query()));
            checks.add(() -> assertEquals("UPDATE t SET id = ?, first_name = ?, last_name = ? WHERE id = ?",
                    PSC.update("t").set(row, rejecting).where(Filters.eq("id", 1)).build().query()));
            checks.add(() -> assertEquals("INSERT INTO t (id, first_name, last_name) VALUES (?, ?, ?)", PSC.insert(row, rejecting).into("t").build().query()));
            checks.add(() -> assertEquals("DELETE first_name, last_name FROM t WHERE id = ?",
                    PSC.delete(KeyedUser.class, rejecting).from("t").where(Filters.eq("id", 1)).build().query()));
            checks.add(() -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(intKey, rejecting)));
        }

        assertAll(checks);
    }

    // ---- @Entity Map subclasses ----

    @Test
    public void mapEntityClassAndInstanceRulesAcrossAllStatements() {
        final MapEntity entity = new MapEntity();
        entity.put("firstName", "x");

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(MapEntity.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(MapEntity.class, Set.of("a"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(MapEntity.class)),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> PSC.insertInto(MapEntity.class, Set.of("a"))).getMessage()
                        .contains("Map entity class has no fixed columns")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert(HashMap.class)),
                () -> assertEquals("INSERT INTO map_entity (first_name) VALUES (?)", PSC.insert(entity).into(MapEntity.class).build().query()),
                () -> assertEquals("SELECT * FROM t", PSC.select(MapEntity.class).from("t").build().query()),
                () -> assertEquals("SELECT * FROM t", PSC.select(MapEntity.class, true).from("t").build().query()),
                () -> assertEquals("SELECT * FROM map_entity WHERE id = ? LIMIT 1",
                        PSC.selectFrom(MapEntity.class).where(Filters.eq("id", 1)).limit(1).build().query()),
                () -> assertEquals("SELECT * FROM map_entity", PSC.selectFrom(MapEntity.class, Set.of()).build().query()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select(MapEntity.class, Set.of("a"))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.selectFrom(MapEntity.class, Set.of("a"))),
                () -> assertEquals("SELECT first_name AS \"firstName\" FROM map_entity", PSC.select("firstName").from(MapEntity.class).build().query()),
                () -> assertEquals("UPDATE map_entity SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class).set(Map.of("firstName", "x")).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_entity SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class, null).set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_entity SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class, Set.of()).set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> PSC.update(MapEntity.class, Set.of("firstName"))).getMessage()
                        .contains("Map entity class has no fixed columns to exclude from")),
                () -> assertThrows(IllegalArgumentException.class, () -> NSC.update(MapEntity.class, Set.of("x"))),
                () -> assertTrue(assertThrows(IllegalStateException.class, () -> PSC.update(MapEntity.class).where(Filters.eq("id", 1)).build()).getMessage()
                        .contains("set() must be called")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(MapEntity.class)).getMessage()
                        .contains("Map entity class has no fixed columns to set")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(MapEntity.class, Set.of("a"))),
                () -> assertThrows(IllegalStateException.class, () -> PSC.select("a").from("t").set(MapEntity.class)),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> PSC.delete(MapEntity.class)).getMessage()
                        .contains("Map entity class has no fixed columns to delete")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.delete(MapEntity.class, Set.of("a"))),
                () -> assertEquals("DELETE FROM map_entity WHERE id = ?", PSC.deleteFrom(MapEntity.class).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("DELETE first_name FROM map_entity WHERE id = ?",
                        PSC.delete("firstName").from(MapEntity.class).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("SELECT count(*) FROM map_entity", PSC.count(MapEntity.class).build().query()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select(HashMap.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update(HashMap.class)),
                () -> assertEquals("UPDATE map_entity USING TTL 5 SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class).usingTTL(5).set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_entity USING TTL 5 AND TIMESTAMP 7000 SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class).usingTTL(5).usingTimestamp(7L).set(Map.of("firstName", "x")).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_entity USING TTL 5 SET first_name = ? WHERE id = ?",
                        PSC.update(MapEntity.class).usingTTL("5").set(entity).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("UPDATE map_entity USING TTL 5 SET first_name = :firstName WHERE id = :id",
                        NSC.update(MapEntity.class).usingTTL(5).set("firstName").where(Filters.eq("id", 1)).build().query()),
                () -> assertTrue(
                        assertThrows(IllegalStateException.class, () -> PSC.update(MapEntity.class).usingTTL(5).where(Filters.eq("id", 1))).getMessage()
                                .contains("set() must be called")),
                () -> assertTrue(assertThrows(IllegalStateException.class, () -> PSC.update(MapEntity.class).usingTTL(5).build()).getMessage()
                        .contains("set() must be called")));

        assertAll(() -> {
            final SP sp = PSC.insert(OrderedMapEntity.of(0, "a")).into("t").build();
            assertEquals("INSERT INTO t (id, name) VALUES (?, ?)", sp.query());
            assertEquals(N.asList(0, "a"), sp.parameters());
        }, () -> {
            final SP sp = PSC.insert(OrderedMapEntity.of(0, "a"), N.asSet("name")).into(OrderedMapEntity.class).build();
            assertEquals("INSERT INTO map_rows (id) VALUES (?)", sp.query());
            assertEquals(N.asList(0), sp.parameters());
        }, () -> {
            final SP sp = PSC.batchInsert(N.asList(OrderedMapEntity.of(0, "a"), OrderedMapEntity.of(1, "b"))).into("t").build();
            assertEquals("BEGIN BATCH INSERT INTO t (id, name) VALUES (?, ?); INSERT INTO t (id, name) VALUES (?, ?); APPLY BATCH", sp.query());
            assertEquals(N.asList(0, "a", 1, "b"), sp.parameters());
        }, () -> {
            final SP sp = PSC.update("t").set(OrderedMapEntity.of(0, "a")).where(Filters.eq("id", 0)).build();
            assertEquals("UPDATE t SET id = ?, name = ? WHERE id = ?", sp.query());
            assertEquals(N.asList(0, "a", 0), sp.parameters());
        }, () -> {
            final SP sp = PSC.update("t").set(OrderedMapEntity.of(0, "a"), N.asSet("id")).where(Filters.eq("id", 0)).build();
            assertEquals("UPDATE t SET name = ? WHERE id = ?", sp.query());
            assertEquals(N.asList("a", 0), sp.parameters());
        });
    }

    // ---- Sub-entity handling ----

    @Test
    public void subEntityPropertiesAreRejectedOutsideSelectExpansionAndBufferIsReleased() {
        for (final Condition condition : List.of(Filters.eq("home", 1), Filters.eq(" home ", 1), Filters.in("home", List.of(1)),
                Filters.in(List.of("id", "home"), List.of(List.of(1, 2))), Filters.and(Filters.eq("id", 1), Filters.gt("home", 1)))) {
            final CqlBuilder select = PSC.select("firstName").from("t", SubEntityPerson.class);
            assertTrue(assertThrows(IllegalArgumentException.class, () -> select.where(condition)).getMessage().contains("names a sub-entity"));
            assertEquals("SELECT first_name AS \"firstName\" FROM t WHERE id = ?", select.where(Filters.eq("id", 1)).build().query());
        }
        assertThrows(IllegalArgumentException.class, () -> PSC.update(SubEntityPerson.class).set("firstName").where("id = 1").onlyIf(Filters.eq("home", 1)));

        for (final String column : List.of("home", "home.street", " home ")) {
            final Map<String, Object> row = Map.of(column, "x");
            final IllegalArgumentException single = assertThrows(IllegalArgumentException.class, () -> PSC.insert(row).into("t", SubEntityPerson.class));
            final IllegalArgumentException batch = assertThrows(IllegalArgumentException.class,
                    () -> PSC.batchInsert(List.of(row, row)).into("t", SubEntityPerson.class));
            assertEquals(single.getMessage(), batch.getMessage());
        }
        assertEquals("BEGIN BATCH INSERT INTO t (work_addr) VALUES (:work_0); APPLY BATCH",
                NSC.batchInsert(List.of(Map.of("work", "x"))).into("t", SubEntityPerson.class).build().query());
        assertEquals("BEGIN BATCH INSERT INTO t (home) VALUES (?); APPLY BATCH", PSC.batchInsert(List.of(Map.of("home", "x"))).into("t").build().query());

        final List<UnaryOperator<CqlBuilder>> sortAndGroupCalls = List.of(b -> b.orderBy("home"), b -> b.orderBy(" home "), b -> b.orderBy("id", "home"),
                b -> b.orderBy(List.of("id", "home")), b -> b.orderBy("home", SortDirection.DESC), b -> b.orderBy(List.of("id", "home"), SortDirection.ASC),
                b -> b.orderBy(Map.of("home", SortDirection.DESC)), b -> b.orderByAsc("home"), b -> b.orderByAsc("id", "home"),
                b -> b.orderByAsc(List.of("home")), b -> b.orderByDesc("home"), b -> b.orderByDesc("id", "home"), b -> b.orderByDesc(List.of("home")),
                b -> b.groupBy("home"), b -> b.groupBy("id", "home"), b -> b.groupBy(List.of("id", "home")));
        for (int i = 0; i < sortAndGroupCalls.size(); i++) {
            final UnaryOperator<CqlBuilder> call = sortAndGroupCalls.get(i);
            final CqlBuilder select = PSC.select("id").from("t", SubEntityPerson.class);
            assertTrue(assertThrows(IllegalArgumentException.class, () -> call.apply(select), "call #" + i).getMessage().contains("names a sub-entity"));
            assertEquals("SELECT id AS \"id\" FROM t GROUP BY id ORDER BY id DESC", select.groupBy("id").orderBy("id", SortDirection.DESC).build().query(),
                    "call #" + i);
        }

        final CqlBuilder dirOrder = PSC.select("id").from("t", SubEntityPerson.class);
        assertThrows(IllegalArgumentException.class, () -> dirOrder.orderBy("id", (SortDirection) null));
        assertThrows(IllegalArgumentException.class, () -> dirOrder.orderBy((List<String>) null, SortDirection.ASC));
        assertThrows(IllegalArgumentException.class, () -> dirOrder.orderBy((Map<String, SortDirection>) null));
        dirOrder.orderBy("id", SortDirection.ASC);
        assertThrows(IllegalStateException.class, () -> dirOrder.orderBy("home", SortDirection.ASC));
        dirOrder.build();
        assertThrows(IllegalStateException.class, () -> dirOrder.orderBy("home", SortDirection.ASC));
        assertThrows(IllegalStateException.class, () -> dirOrder.orderBy((List<String>) null, SortDirection.ASC));
        assertThrows(IllegalStateException.class, () -> dirOrder.orderBy(Map.of("home", SortDirection.ASC)));

        for (final CqlBuilder delete : List.of(PSC.delete("home"), PSC.delete("firstName", " home "), PSC.delete(List.of("firstName", "home")))) {
            assertTrue(assertThrows(IllegalArgumentException.class, () -> delete.from("t", SubEntityPerson.class)).getMessage().contains("names a sub-entity"));
        }

        assertAll(() -> assertEquals("SELECT id AS \"id\" FROM t WHERE sub_entity_addr.street = ? AND work_addr = ?",
                PSC.select("id").from("t", SubEntityPerson.class).where(Filters.and(Filters.eq("home.street", "s"), Filters.eq("work", "w"))).build().query()),
                () -> assertEquals("SELECT id FROM t WHERE home = ?", PSC.select("id").from("t").where(Filters.eq("home", 1)).build().query()),
                () -> assertEquals("SELECT id AS \"id\" FROM t GROUP BY sub_entity_addr.street, work_addr ORDER BY sub_entity_addr.street, work_addr",
                        PSC.select("id").from("t", SubEntityPerson.class).groupBy("home.street", "work").orderBy("home.street", "work").build().query()),
                () -> assertEquals("SELECT id AS \"id\" FROM t ORDER BY work_addr DESC",
                        PSC.select("id").from("t", SubEntityPerson.class).orderByDesc("work").build().query()),
                () -> assertEquals("SELECT id AS \"id\" FROM t ORDER BY sub_entity_addr.street ASC, work_addr ASC",
                        PSC.select("id").from("t", SubEntityPerson.class).orderBy(List.of("home.street", "work"), SortDirection.ASC).build().query()),
                () -> assertEquals("SELECT id AS \"id\" FROM t ORDER BY sub_entity_addr.street DESC",
                        PSC.select("id").from("t", SubEntityPerson.class).orderBy(Map.of("home.street", SortDirection.DESC)).build().query()),
                () -> assertEquals("SELECT id FROM t ORDER BY home DESC", PSC.select("id").from("t").orderByDesc("home").build().query()),
                () -> assertEquals("DELETE sub_entity_addr.street, work_addr FROM t WHERE id = ?",
                        PSC.delete("home.street", "work").from("t", SubEntityPerson.class).where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("DELETE first_name, work_addr FROM t WHERE id = ?",
                        PSC.delete(SubEntityPerson.class).from("t").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("DELETE home FROM t WHERE id = ?", PSC.delete("home").from("t").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("SELECT sub_entity_addr.street AS \"home.street\", sub_entity_addr.desc AS \"home.desc\" FROM t",
                        PSC.select("home").from("t", SubEntityPerson.class).build().query()),
                () -> assertEquals(
                        "SELECT id AS \"id\", first_name AS \"firstName\", work_addr AS \"work\", sub_entity_addr.street AS \"home.street\", sub_entity_addr.\"desc\" AS \"home.desc\" FROM t",
                        PSC.select(SubEntityPerson.class, true).from("t").build().query()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t", SubEntityPerson.class).set("home.street")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.insert("home.street").into("t", SubEntityPerson.class)),
                () -> assertEquals("UPDATE t SET work.street = ? WHERE id = ?",
                        PSC.update("t", SubEntityPerson.class).set("work.street").where(Filters.eq("id", 1)).build().query()),
                () -> assertEquals("SELECT home.street AS \"home.street\" FROM t", PSC.select("home.street").from("t").build().query()));

        final Map<String, String> singleColumns = Map.of("\"home\"", "\"home\"", "home['x']", "home['x']", "token(home)", "token(home)", "work.street",
                "work.street", "work_addr", "work_addr", " work ", "work_addr");
        singleColumns.forEach((name, rendered) -> {
            assertEquals("SELECT id AS \"id\" FROM t WHERE " + rendered + " = ?",
                    PSC.select("id").from("t", SubEntityPerson.class).where(Filters.eq(name, 1)).build().query());
            assertEquals("SELECT id AS \"id\" FROM t WHERE (id, " + rendered + ") IN ((?, ?))",
                    PSC.select("id").from("t", SubEntityPerson.class).where(Filters.in(List.of("id", name), List.of(List.of(1, 2)))).build().query());
        });

        final int before = QueryBuilderLeakAssertions.activeStringBuilderCounter().get();
        assertThrows(IllegalArgumentException.class, () -> PSC.renderCondition(Filters.eq("home", 1), SubEntityPerson.class));
        assertEquals(before, QueryBuilderLeakAssertions.activeStringBuilderCounter().get());
    }

    // ---- Subclass extension hooks ----

    @Test
    public void subclassExtensionHooksValidateStagedRowsFromSetAndNestedWhere() {
        final StagedBuilder batchBuilder = new StagedBuilder(OperationType.ADD);
        assertThrows(IllegalStateException.class, () -> batchBuilder.into("items"));
        batchBuilder.rows(List.of(Map.of()));
        assertThrows(IllegalArgumentException.class, () -> batchBuilder.into("items"));
        batchBuilder.rows(List.of(Map.of("id", 1), Map.of("name", "Ada")));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> batchBuilder.into("items")).getMessage().contains("row 1"));
        batchBuilder.rows(List.of(Map.of("id", 1), Map.of("id", 2)));
        final SP batch = batchBuilder.into("items").build();
        assertEquals("BEGIN BATCH INSERT INTO items (id) VALUES (?); INSERT INTO items (id) VALUES (?); APPLY BATCH", batch.query());
        assertEquals(List.of(1, 2), batch.parameters());

        final StagedBuilder queryBuilder = new StagedBuilder(OperationType.QUERY);
        queryBuilder.rows(List.of(Map.of("id", 1)));
        assertThrows(IllegalStateException.class, () -> queryBuilder.into("items"));
        queryBuilder.rows(null);
        assertThrows(IllegalStateException.class, () -> queryBuilder.appendOperationBeforeFrom("items"));
        queryBuilder.select("id");
        queryBuilder.from("items");
        assertThrows(IllegalStateException.class, () -> queryBuilder.appendOperationBeforeFrom("other"));
        assertEquals("SELECT id FROM items", queryBuilder.build().query());

        final CqlBuilder query = PSC.select("id").from("items");
        assertThrows(IllegalStateException.class, () -> query.set((Object) Map.of("name", "Ada"), Set.of()));
        assertThrows(IllegalStateException.class, () -> query.set(List.of("name")));
        assertThrows(IllegalStateException.class, () -> query.set(String.class, Set.of()));
        assertThrows(IllegalArgumentException.class, () -> query.appendStringExpr(" ", false));
        final And nestedWhere = mock(And.class);
        doReturn(Operator.AND).when(nestedWhere).operator();
        doReturn(ImmutableList.of(Filters.where(Filters.eq("id", 2)))).when(nestedWhere).conditions();
        assertTrue(assertThrows(IllegalArgumentException.class, () -> query.appendCondition(nestedWhere)).getMessage().contains("Nested WHERE"));
        assertEquals("SELECT id FROM items WHERE id = 3 LIMIT 1", query.where("id = 3 -- chosen").limit(1).build().query());

        final CqlBuilder update = PSC.update("items");
        assertThrows(IllegalArgumentException.class, () -> update.set((Object) List.of("name"), Set.of()));
        assertEquals("UPDATE items SET name = ?", update.set("name", "Ada").build().query());
    }

    // ---- Additional builder validation & clause boundaries ----

    @Test
    public void appendRejectsUnclosedBlockCommentsAfterCqlLiteralsAndComments() {
        assertAll(
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").append("WHERE a = 'C:\\' /* unclosed")).getMessage()
                                .contains("block comment")),
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").append("WHERE a = $$'$$ /* unclosed")).getMessage()
                                .contains("block comment")),
                () -> assertTrue(
                        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").append("WHERE a = 1 // '\n /* unclosed")).getMessage()
                                .contains("block comment")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").append("WHERE a = `x` /* unclosed")).getMessage()
                        .contains("block comment")),
                () -> assertEquals("SELECT a FROM t WHERE a = 'C:\\' /* ok */ LIMIT 1",
                        PSC.select("a").from("t").append("WHERE a = 'C:\\' /* ok */").limit(1).build().query()));
    }

    @Test
    public void groupByAllowsDescAscColumnNamesAndGuardsUnmatchedClosingParen() {
        assertAll(() -> assertEquals("SELECT * FROM t GROUP BY desc", PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("desc"))).build().query()),
                () -> assertEquals("SELECT * FROM t GROUP BY a, asc",
                        PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("a, asc"))).build().query()),
                () -> assertEquals("SELECT * FROM t GROUP BY addr.desc",
                        PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("addr.desc"))).build().query()),
                () -> assertEquals("SELECT * FROM t GROUP BY a), b", PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("a), b"))).build().query()),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("a DESC")))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("a, b ASC")))),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.select("*").from("t").append(Filters.groupBy(Filters.expr("a) DESC")))));
    }

    @Test
    public void rejectsNestedWhereInsideBinaryOrInConditions() {
        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.select("*").from("t").where(Filters.eq("a", Filters.where(Filters.eq("b", 1)))).build()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> PSC.select("*").from("t").where(Filters.in("a", List.of(Filters.where(Filters.eq("b", 1))))).build()),
                () -> assertEquals("SELECT * FROM t WHERE a = ?", PSC.select("*").from("t").append(Filters.where(Filters.eq("a", 1))).build().query()));
    }

    @Test
    public void setStringChecksBuilderStateBeforeBlankExpression() {
        assertAll(() -> assertThrows(IllegalStateException.class, () -> PSC.select("a").from("t").set("   ")),
                () -> assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("   ")));
    }

    @Test
    public void appendSetRestoresTableEntityClassOnFailure() {
        final CqlBuilder builder = PSC.update(ItemTableBean.class);
        assertThrows(IllegalArgumentException.class, () -> builder.set(new OtherKeyOnlyBean()));
        final SP sp = builder.set("itemName").where(Filters.eq("id", "k1")).build();
        assertEquals("UPDATE items SET item_name = ? WHERE id = ?", sp.query());
        assertEquals(List.of("k1"), sp.parameters());
    }

    @Test
    public void batchInsertClausesIgnoreSemicolonsInsideRawValues() {
        final Map<String, Object> first = new LinkedHashMap<>();
        first.put("id", 1);
        first.put("value", "a;b");
        final Map<String, Object> second = new LinkedHashMap<>();
        second.put("id", 2);
        second.put("value", "c USING d");

        final String cql = SCCB.batchInsert(List.of(first, second)).into("events").usingTTL(60).ifNotExists().build().query();

        assertEquals("BEGIN BATCH INSERT INTO events (id, value) VALUES (1, 'a;b') IF NOT EXISTS USING TTL 60;"
                + " INSERT INTO events (id, value) VALUES (2, 'c USING d') IF NOT EXISTS USING TTL 60; APPLY BATCH", cql);
    }

    @Test
    public void usingTTLRejectsNegativeValue() {
        assertThrows(IllegalArgumentException.class, () -> PSC.insert("id").into("events").usingTTL(-1));
    }

    // ---- Helpers & fixtures ----

    static Stream<Arguments> allDsls() {
        return Stream.of(Arguments.of("NSB", NSB, "firstName", ":id", "firstName = :firstName"),
                Arguments.of("NSC", NSC, "first_name", ":id", "first_name = :firstName"),
                Arguments.of("NAC", NAC, "FIRST_NAME", ":id", "FIRST_NAME = :firstName"),
                Arguments.of("NLC", NLC, "firstName", ":id", "firstName = :firstName"), Arguments.of("PSB", PSB, "firstName", "?", "firstName = ?"),
                Arguments.of("PSC", PSC, "first_name", "?", "first_name = ?"), Arguments.of("PAC", PAC, "FIRST_NAME", "?", "FIRST_NAME = ?"),
                Arguments.of("PLC", PLC, "firstName", "?", "firstName = ?"), Arguments.of("SCCB", SCCB, "first_name", "123", "first_name = 'John'"),
                Arguments.of("ACCB", ACCB, "FIRST_NAME", "123", "FIRST_NAME = 'John'"), Arguments.of("LCCB", LCCB, "firstName", "123", "firstName = 'John'"));
    }

    private static Map<String, Function<CqlBuilder.Dsl, SP>> dialectProbeStatements() {
        final Map<String, Function<CqlBuilder.Dsl, SP>> statements = new LinkedHashMap<>();
        final Map<String, Object> props = new LinkedHashMap<>();
        props.put("firstName", "x" + BACKSLASH + "y");
        props.put("flag", true);

        statements.put("select alias + limit", dsl -> dsl.select("firstName", "lastName").from("account").where(Filters.eq("flag", true)).limit(5).build());
        statements.put("select boolean literal", dsl -> dsl.select("firstName").from("account").where(Filters.eq("flag", false)).build());
        statements.put("select backslash literal", dsl -> dsl.select("firstName").from("account").where(Filters.eq("lastName", "x" + BACKSLASH + "y")).build());
        statements.put("select raw where with a list",
                dsl -> dsl.select("firstName").from("account").where("a IN [1, 2] AND lastName = 'it''s'").limit(1).build());
        statements.put("select order by + limit",
                dsl -> dsl.select("firstName").from("account").where(Filters.eq("id", 1)).orderBy("lastName").limit(3).build());
        statements.put("select trailing // comment", dsl -> dsl.select("firstName").from("account").append("// c").build());
        statements.put("insert columns", dsl -> dsl.insert("firstName", "flag").into("account").build());
        statements.put("insert map", dsl -> dsl.insert(props).into("account").build());
        statements.put("update", dsl -> dsl.update("account").set(props).where(Filters.eq("id", 1)).build());
        statements.put("delete", dsl -> dsl.deleteFrom("account").where(Filters.and(Filters.eq("id", 1), Filters.eq("flag", true))).build());
        return statements;
    }

    private static final class StagedBuilder extends CqlBuilder {
        StagedBuilder(final OperationType operation) {
            super(PSC.sqlDialect);
            _op = operation;
        }

        void rows(final List<Map<String, Object>> rows) {
            _propsList = rows;
        }

        void select(final String column) {
            _propOrColumnNames = List.of(column);
        }
    }

    private static final class TestNumber extends Number {
        private static final long serialVersionUID = 1L;
        private final String text;
        private final double value;

        TestNumber(final String text, final double value) {
            this.text = text;
            this.value = value;
        }

        @Override
        public int intValue() {
            return (int) value;
        }

        @Override
        public long longValue() {
            return (long) value;
        }

        @Override
        public float floatValue() {
            return (float) value;
        }

        @Override
        public double doubleValue() {
            return value;
        }

        @Override
        public String toString() {
            return text;
        }
    }

    public static class RegKeyUser {
        private String userId;
        private String tenantId;
        private String name;
        private int score;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getTenantId() {
            return tenantId;
        }

        public void setTenantId(final String tenantId) {
            this.tenantId = tenantId;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public int getScore() {
            return score;
        }

        public void setScore(final int score) {
            this.score = score;
        }
    }

    public static class LateKeyUser {
        private String userId;
        private String name;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class UpperUrlFieldEntity {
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

    public static class KeyedUser {
        @Id
        private long id;
        private String firstName;
        private String lastName;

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

        public String getLastName() {
            return lastName;
        }

        public void setLastName(final String lastName) {
            this.lastName = lastName;
        }
    }

    @Table("\"order\"")
    public static class QuotedKeywordOrder {
        @Id
        private long id;
        @Column("\"desc\"")
        private String desc;
        private String group;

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

        public String getGroup() {
            return group;
        }

        public void setGroup(final String group) {
            this.group = group;
        }
    }

    public static class DriverKeyword {
        @Id
        private long id;
        @Column("Default")
        private String fallback;
        @Column("\"Default\"")
        private String exact;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getFallback() {
            return fallback;
        }

        public void setFallback(final String fallback) {
            this.fallback = fallback;
        }

        public String getExact() {
            return exact;
        }

        public void setExact(final String exact) {
            this.exact = exact;
        }
    }

    public static class Order {
        @Id
        private long id;
        private String desc;
        private String group;
        @Column("token")
        private String tok;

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

        public String getGroup() {
            return group;
        }

        public void setGroup(final String group) {
            this.group = group;
        }

        public String getTok() {
            return tok;
        }

        public void setTok(final String tok) {
            this.tok = tok;
        }
    }

    public static class QuotedUdtField {
        @Id
        private long id;
        @Column("\"Addr\".desc")
        private String d;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getD() {
            return d;
        }

        public void setD(final String d) {
            this.d = d;
        }
    }

    @Entity(name = "map_entity")
    public static class MapEntity extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    @Table("map_rows")
    public static class OrderedMapEntity extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        static OrderedMapEntity of(final Object id, final Object name) {
            final OrderedMapEntity row = new OrderedMapEntity();
            row.put("id", id);
            row.put("name", name);
            return row;
        }
    }

    public static class SubEntityAddr {
        private String street;
        private String desc;

        public String getStreet() {
            return street;
        }

        public void setStreet(final String street) {
            this.street = street;
        }

        public String getDesc() {
            return desc;
        }

        public void setDesc(final String desc) {
            this.desc = desc;
        }
    }

    public static class SubEntityPerson {
        @Id
        private long id;
        private String firstName;
        private SubEntityAddr home;
        @Column("work_addr")
        private SubEntityAddr work;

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

        public SubEntityAddr getWork() {
            return work;
        }

        public void setWork(final SubEntityAddr work) {
            this.work = work;
        }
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
}
