/*
 * Copyright (c) 2016, Haiyang Li.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlText.findClosingCqlQuote;
import static com.landawn.abacus.da.cassandra.CqlText.indexOf;
import static com.landawn.abacus.da.cassandra.CqlText.matchesAt;
import static com.landawn.abacus.da.cassandra.CqlText.skipBlockComment;
import static com.landawn.abacus.da.cassandra.CqlText.skipDollarQuoted;
import static com.landawn.abacus.da.cassandra.CqlText.skipLineComment;
import static com.landawn.abacus.da.cassandra.CqlText.skipQuoted;
import static com.landawn.abacus.da.cassandra.CqlText.skipQuotedOrComment;
import static com.landawn.abacus.util.SK._SPACE;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.regex.Pattern;

import com.landawn.abacus.annotation.Beta;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.AbstractQueryBuilder;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.QueryUtil.ColumnInfo;
import com.landawn.abacus.query.SortDirection;
import com.landawn.abacus.query.SqlDialect;
import com.landawn.abacus.query.SqlDialect.SqlPolicy;
import com.landawn.abacus.query.condition.Between;
import com.landawn.abacus.query.condition.Binary;
import com.landawn.abacus.query.condition.Cell;
import com.landawn.abacus.query.condition.Clause;
import com.landawn.abacus.query.condition.ComposableCell;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.query.condition.Criteria;
import com.landawn.abacus.query.condition.Having;
import com.landawn.abacus.query.condition.In;
import com.landawn.abacus.query.condition.InSubQuery;
import com.landawn.abacus.query.condition.Junction;
import com.landawn.abacus.query.condition.Limit;
import com.landawn.abacus.query.condition.NotBetween;
import com.landawn.abacus.query.condition.NotIn;
import com.landawn.abacus.query.condition.NotInSubQuery;
import com.landawn.abacus.query.condition.Operator;
import com.landawn.abacus.query.condition.SqlExpression;
import com.landawn.abacus.query.condition.SubQuery;
import com.landawn.abacus.query.condition.Where;
import com.landawn.abacus.util.Array;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.IntList;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Objectory;
import com.landawn.abacus.util.OperationType;
import com.landawn.abacus.util.SK;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.u.Optional;

/**
 * Builds Cassandra SELECT, INSERT, UPDATE and DELETE statements.
 * Create a builder for each statement with a {@link Dsl} such as {@link Dsl#PSC}, then call {@link #build()}
 * to obtain the CQL text and any supplied parameter values. A column-only template, such as
 * {@code PSC.insert("id").into("items")}, leaves the actual values for the caller to supply when executing it.
 *
 * <p>Use bind parameters for application data. The builder validates clause placement and the lexical boundaries
 * of raw fragments. It cannot check primary keys, declared types or other constraints of the target schema.</p>
 *
 * <h2>Builder Variants</h2>
 * <p>Use one of the predefined {@link Dsl} constants depending on the parameter style and naming policy you
 * want for the generated CQL. Each constant is a {@code Dsl} bound to a specific {@link SqlDialect}; call one
 * of its statement methods ({@code insert}, {@code select}, {@code update}, {@code deleteFrom}, etc.) to obtain
 * a fresh {@link CqlBuilder}.</p>
 * <ul>
 *   <li><b>Un-parameterized / raw CQL (values embedded directly):</b>
 *       {@link Dsl#SCCB} (snake_case columns), {@link Dsl#ACCB} (SCREAMING_SNAKE_CASE columns),
 *       {@link Dsl#LCCB} (camelCase columns). These are deprecated due to CQL-injection risk.</li>
 *   <li><b>Question-mark / positional parameters ({@code ?}):</b>
 *       {@link Dsl#PSB} (no name change), {@link Dsl#PSC} (snake_case columns),
 *       {@link Dsl#PAC} (SCREAMING_SNAKE_CASE columns), {@link Dsl#PLC} (camelCase columns).</li>
 *   <li><b>Named parameters ({@code :name}):</b>
 *       {@link Dsl#NSB} (no name change), {@link Dsl#NSC} (snake_case columns),
 *       {@link Dsl#NAC} (SCREAMING_SNAKE_CASE columns), {@link Dsl#NLC} (camelCase columns).</li>
 * </ul>
 *
 * <h2>Usage Examples</h2>
 * <pre>{@code
 * // SELECT with WHERE clause
 * String selectCql = PSC.select("id", "name", "email")
 *                       .from("users")
 *                       .where(Filters.eq("status", "active"))
 *                       .build().query();
 * // Result: SELECT id, name, email FROM users WHERE status = ?
 *
 * // INSERT with TTL
 * String insertCql = PSC.insert("id", "sessionToken", "createdAt")
 *                       .into("user_sessions")
 *                       .usingTTL(3600)  // 1 hour TTL
 *                       .build().query();
 * // Result: INSERT INTO user_sessions (id, session_token, created_at) VALUES (?, ?, ?) USING TTL 3600
 *
 * // UPDATE with lightweight transaction
 * String updateCql = PSC.update("users")
 *                       .set("lastLogin")
 *                       .where(Filters.eq("id", userId))
 *                       .onlyIf(Filters.eq("status", "active"))
 *                       .build().query();
 * // Result: UPDATE users SET last_login = ? WHERE id = ? IF status = ?
 *
 * // DELETE with conditional existence check
 * String deleteCql = PSC.deleteFrom("expired_sessions")
 *                       .where(Filters.eq("id", sessionId))
 *                       .ifExists()
 *                       .build().query();
 * // Result: DELETE FROM expired_sessions WHERE id = ? IF EXISTS
 * }</pre>
 *
 * <h2>Cassandra-Specific Capabilities</h2>
 * <ul>
 *   <li><b>TTL (Time To Live):</b> {@code usingTTL(seconds)} for automatic data expiration</li>
 *   <li><b>Timestamps:</b> {@code usingTimestamp(timestamp)} for precise operation timing</li>
 *   <li><b>Lightweight Transactions:</b> {@code onlyIf()}, {@code ifExists()}, {@code ifNotExists()} for consistency</li>
 *   <li><b>Allow Filtering:</b> {@code allowFiltering()} for server-side filtering (use with caution)</li>
 * </ul>
 *
 * <p>The following inherited SQL-only methods fail fast instead of rendering CQL that Cassandra rejects. These throw
 * {@link UnsupportedOperationException} (after the closed-builder check): {@code limit(count, offset)}, {@code offset(...)}
 * and {@code offsetRows(...)} (use {@code limit(count)} with the driver's paging state); {@code fetchFirstRows(...)} and
 * {@code fetchNextRows(...)} (use {@code limit(count)}); both {@code having(...)} overloads; {@code forUpdate()}; every
 * set-operation method, that is {@code union(...)}, {@code unionAll(...)}, {@code intersect(...)}, {@code except(...)} and
 * {@code minus(...)} with a {@code String} or a {@code CqlBuilder} argument and {@code unionSelect(...)},
 * {@code unionAllSelect(...)}, {@code intersectSelect(...)}, {@code exceptSelect(...)} and {@code minusSelect(...)}; and the
 * {@code groupBy(...)} overloads that take a {@link SortDirection} ({@code groupBy(String, SortDirection)},
 * {@code groupBy(Collection, SortDirection)} and {@code groupBy(Map)}), with the inherited {@code groupByAsc(...)} and
 * {@code groupByDesc(...)} shortcuts that delegate to them, because CQL GROUP BY has no ASC/DESC; and
 * {@code distinctOn(...)} and {@code distinctRow()} (CQL has only a plain {@code DISTINCT}, see {@code distinct()}); and
 * {@code toSubQuery()}, because CQL has no subqueries. These throw
 * {@link IllegalArgumentException}: a condition passed to {@code append(...)} (hence {@code appendIf(...)} and
 * {@code appendIfOrElse(...)}), {@code where(...)} or {@code Dsl.renderCondition(...)} that is a HAVING clause, a set-operation
 * clause ({@code Union}, {@code UnionAll}, {@code Intersect}, {@code Except} or {@code Minus}), a {@code GroupBy} clause whose
 * sort list carries a direction (such as {@code Filters.groupByDesc(...)}), a {@code Limit} rendering OFFSET or FETCH, or a
 * {@code Criteria} carrying any of them or a {@code DISTINCT ON (...)}/{@code DISTINCTROW} select modifier; and
 * {@code from(CqlBuilder, alias)} (a derived table). On an UPDATE or DELETE statement, whose CQL grammar ends with the WHERE
 * and IF clauses, {@code limit(count)}, every {@code orderBy(...)} method and an appended {@code Limit} or {@code OrderBy}
 * clause (standalone or inside a {@code Criteria}) throw {@link IllegalStateException}, as the parent builder already does for
 * GROUP BY there.</p>
 *
 * <p>Raw CQL text that the builder splices into the statement is checked before anything is written, and rejected with
 * {@link IllegalArgumentException} (the builder is then left unchanged) when it contains a {@code ;} statement separator
 * outside quotes and comments (a trailing one included), ends inside an unclosed string literal, quoted identifier,
 * {@code $$} string or block comment, or contains nothing but comments. This covers raw expressions ({@code where(String)},
 * {@code onlyIf(String)}, {@code Filters.expr(...)}, a {@code SqlExpression} condition or value, for example in
 * {@code set(Map)}, the sort list of an appended {@code OrderBy}/{@code GroupBy} clause, and {@code selectModifier(String)}),
 * the values of {@code usingTTL(...)}/{@code usingTimestamp(...)}, column names and expressions ({@code select(...)},
 * {@code orderBy(...)}, {@code groupBy(...)}), which must not contain a comment token at all, and the raw fragments of
 * {@code append(String)}, {@code appendIf(boolean, String)} and {@code appendIfOrElse(boolean, String, String)}, which
 * may hold only comments; so {@code where("a = 1;")}, {@code Filters.expr("a = 1;")}, {@code orderBy("a;")} and
 * {@code append("WHERE a = 1;")} throw. Apart from these checks an appended fragment is emitted as written, without the
 * naming-policy conversion that a raw expression gets, and followed by a line break when it ends inside a {@code --} or
 * {@code //} line comment (a CQL line comment must end with one). CQL has no {@code #} line comments.
 * A bare {@code #} in a raw expression remains in the statement for Cassandra to reject.</p>
 *
 * <p>On a SELECT, {@code groupBy(String...)}/{@code groupBy(Collection)},
 * {@code limit(count)} and {@code orderBy(...)} (with or without a direction) render as usual; a raw
 * {@code selectModifier(String)} that passes the checks above is inserted as written, without its leading and trailing
 * whitespace, when it is set after {@code from(...)}, while one set before {@code from(...)} is rendered later like a
 * {@code where(String)} expression, its comments dropped and its identifier tokens normalized by the naming policy
 * ({@code "JSON"} renders {@code json} under {@code PSC}; see {@link #selectModifier(String)}); and in particular
 * the {@code join(...)}/{@code leftJoin(...)}/... methods still render a JOIN clause exactly as written, which Cassandra
 * rejects only when the statement is executed.</p>
 *
 * <h2>Thread Safety</h2>
 * <p>This builder is <b>NOT thread-safe</b>. Each thread should use its own builder instance.
 * The builder maintains internal state during query construction and must not be shared across threads.
 * The {@link Dsl} constants, however, are immutable and thread-safe.</p>
 *
 * <h2>Resource Management</h2>
 * <p>The builder uses internal resources that are automatically released when {@code build()} (or {@code apply()}/{@code accept()})
 * is called. After calling any of these terminal methods, the builder cannot be reused. Always call one of them
 * to properly finalize the query and release resources.</p>
 *
 * <h2>Naming Policy</h2>
 * <p>Column names are automatically transformed according to the naming policy of the chosen
 * {@link Dsl} constant (e.g. camelCase property names become snake_case column names under
 * {@code PSC}/{@code NSC}). Explicit table-name strings are used as written (apart from the reserved-keyword quoting
 * described next); table names derived from an entity class follow the naming policy unless overridden by {@code @Table}.</p>
 *
 * <p>A generated SELECT omits an automatic alias that would hide another property's column. This includes
 * swapped {@code @Column} names and a quoted {@code "firstName"} beside a conventional {@code first_name}.
 * Explicit SELECT aliases still apply. Each record component must resolve to a distinct bean property
 * and backing field, even when the components have different {@code @Column} annotations.
 * A generated INSERT, SET or column DELETE list rejects properties addressing the same column. In SET and
 * column DELETE lists for a bean, that check also includes its primary-key columns. CQL folds unquoted identifiers
 * to lowercase, so quote mixed-case column names that must remain distinct. The check spans successive calls
 * to {@code set(...)} and includes the keys of each bean used in the update. Raw expressions and subscripts
 * are outside the scope of this check.</p>
 *
 * <p>The entity class supplied to {@code update(...)} controls the property mapping for later clauses.
 * For an update without a bean mapping, the first successful bean or bean class passed to {@code set(...)}
 * supplies it. A different bean passed to a later {@code set(...)} maps only its own assignments.
 * For example, {@code update(Account.class).set(changes).where(Filters.eq("id", 7))} resolves
 * {@code id} against {@code Account} even if {@code changes} uses a different property name.
 * Callbacks that supply SET columns or values must not modify or build the same statement.
 * A nested SET, USING or WHERE clause or a call to {@code build()} throws {@link IllegalStateException}.</p>
 *
 * <p>In map and UDT literals, a property after a key separator is mapped with or without intervening whitespace.
 * For example, if {@code array} maps to {@code arr}, both {@code {'k':array[0]}} and {@code {'k': array[0]}}
 * reference {@code arr[0]}. A bind marker such as {@code :array} keeps its name.</p>
 *
 * <p>Column and table names are rendered unquoted, except a name that is a <i>reserved</i> CQL keyword (Cassandra's
 * {@code reserved_keywords.txt}, for example {@code desc}, {@code order}, {@code select}, {@code from}, {@code limit} or
 * {@code token}, and the DataStax driver's additional {@code default}, {@code mbean}, {@code mbeans}, {@code replace} and
 * {@code unset}), which Cassandra rejects unquoted: it is rendered quoted in lower case, whatever the naming policy
 * ({@code desc}, {@code DESC} and {@code Desc} all become {@code "desc"}, the column an unquoted name denotes, since CQL
 * reads an unquoted name in lower case). This applies to every column and table name the builder renders, whether it
 * comes from an entity mapping ({@code @Column}/{@code @Table} or the entity's property and class names) or from the
 * caller ({@code select(...)}, {@code insert(...)}, {@code set(...)}, {@code orderBy(...)}, {@code groupBy(...)},
 * {@code from(...)}, {@code into(...)}, {@code update(...)}, {@code deleteFrom(...)}, a {@code Filters} condition), and to
 * each part of a dotted name ({@code ks.order} becomes {@code ks."order"}, the UDT field {@code addr.desc} becomes
 * {@code addr."desc"}). It does not apply to names inside function calls ({@code token(id)}, {@code writetime(desc)}) or
 * other expressions, including one string that holds more than a name ({@code "desc, limit"}, {@code "desc DESC"},
 * {@code "desc = desc + 1"}; pass the names as separate arguments, and a direction as a {@link SortDirection}, instead),
 * to aliases, to raw expression text ({@code Filters.expr(...)} and the sort list of a {@code Criteria} or appended
 * {@code OrderBy}/{@code GroupBy} clause, which reach the builder as expression text), to the column list that a bare
 * sub-entity property name expands to ({@code select("home")}, described next), or to {@code null},
 * {@code nan} and {@code infinity}, which are also literal values ({@code SELECT NULL FROM t} is valid CQL); quote such a
 * name yourself. A non-reserved keyword such as {@code group}, {@code value}, {@code key} or {@code ttl} is valid
 * unquoted and is rendered unquoted. Mapping a property or entity to a quoted name, for example
 * {@code @Column(name = "\"desc\"")} or {@code @Table(name = "\"order\"")}, or passing the quoted name (the Java string
 * {@code "\"desc\""}), still works, but is no longer needed for a reserved keyword: a quoted name is rendered verbatim
 * by every naming policy, and is case-sensitive in CQL.</p>
 *
 * <p>A sub-entity property (a bean-typed property not mapped by {@code @Column}) has its columns prefixed with the table
 * name of the sub-entity's <i>class</i>, not with the property name, which only the SELECT alias carries: for an entity
 * whose {@code home} property is an {@code Addr} bean, {@code PSC.select("home")} renders
 * {@code addr.street AS "home.street", addr.desc AS "home.desc"} (the expanded list is not keyword-quoted, whereas
 * {@code select(entityClass, true)}, which lists each nested property, renders {@code addr."desc" AS "home.desc"}), and
 * the dotted name {@code "home.street"} renders {@code addr.street} in {@code SELECT}, {@code WHERE} and column
 * {@code DELETE}, not the UDT-field reference {@code home.street}; as a {@code SET} or {@code INSERT} target it is rejected
 * with an {@code IllegalArgumentException}, since its column belongs to the sub-entity's table, and so is the bare
 * {@code "home"} everywhere but in {@code select(...)} (a condition, {@code orderBy(...)}, {@code groupBy(...)} or a column
 * {@code DELETE}), where it would stand for several columns of that table. A bean property mapped with
 * {@code @Column} is a plain column instead ({@code "home.street"} then renders {@code home.street}), as is any dotted
 * name rendered without that entity class.</p>
 *
 * <p>The named-parameter DSLs ({@code NSB}, {@code NSC}, {@code NAC}, {@code NLC}) name a value's marker after its
 * property or column, unquoted, so a reserved-keyword column gets a reserved marker ({@code UPDATE t SET "desc" = :desc}),
 * which Cassandra's own parser rejects as well. A {@link CassandraExecutor} prepares CQL text through {@link ParsedCql},
 * which replaces every named marker with {@code ?}, so such a statement runs there unchanged; to hand it to the driver
 * yourself, use a positional DSL ({@code PSC}, ...) or {@code ParsedCql.parse(cql).parameterizedCql()}.</p>
 *
 * @see com.landawn.abacus.query.Filters
 * @see CassandraExecutor
 * @see ParsedCql
 */
public class CqlBuilder extends AbstractQueryBuilder<CqlBuilder> { // NOSONAR

    /** Logger shared by this builder and its nested {@code Dsl} subclasses. */
    protected static final Logger logger = LoggerFactory.getLogger(CqlBuilder.class);

    private static final String SPACE_USING = " USING ";

    private static final String TTL = "TTL";

    private static final String TIMESTAMP = "TIMESTAMP";

    private static final String ARRAY = "array";

    // The four digits alone are the first word of the date form, P0001-02-03T04:05:06. Its other words start with a digit.
    private static final Pattern ISO_DURATION = Pattern
            .compile("P(?=T?\\d)(?:\\d{4}|\\d+W|(?:\\d+Y)?(?:\\d+M)?(?:\\d+D)?(?:T(?=\\d)(?:\\d+H)?(?:\\d+M)?(?:\\d+S)?)?)");

    private static final String MSG_OFFSET_NOT_SUPPORTED = "Cassandra CQL does not support OFFSET; use limit(count) and page with the driver's paging state instead";

    private static final String MSG_HAVING_NOT_SUPPORTED = "Cassandra CQL does not support HAVING";

    private static final String MSG_FETCH_NOT_SUPPORTED = "Cassandra CQL does not support FETCH FIRST/NEXT ... ROWS ONLY; use limit(count) instead";

    private static final String MSG_FOR_UPDATE_NOT_SUPPORTED = "Cassandra CQL does not support FOR UPDATE (row locking); use a lightweight transaction (onlyIf(...)/ifExists()) for a conditional write instead";

    private static final String MSG_GROUP_BY_DIRECTION_NOT_SUPPORTED = "Cassandra CQL does not support GROUP BY with a sort direction (ASC/DESC); use groupBy(String...) and sort with orderBy(...) instead";

    private static final String MSG_DISTINCT_ON_NOT_SUPPORTED = "Cassandra CQL does not support DISTINCT ON (...); use distinct(), which CQL allows on partition key and static columns only";

    private static final String MSG_DISTINCTROW_NOT_SUPPORTED = "Cassandra CQL does not support DISTINCTROW; use distinct(), which CQL allows on partition key and static columns only";

    /** A select modifier rendering SQL's {@code DISTINCT ON (...)} (as {@code Criteria.Builder.distinctOn(...)} stores it). */
    private static final Pattern DISTINCT_ON_MODIFIER = Pattern.compile("^\\s*DISTINCT\\s+ON\\b", Pattern.CASE_INSENSITIVE);

    /** A select modifier rendering MySQL's {@code DISTINCTROW} (as {@code Criteria.Builder.distinctRow()} stores it). */
    private static final Pattern DISTINCTROW_MODIFIER = Pattern.compile("^\\s*DISTINCTROW\\b", Pattern.CASE_INSENSITIVE);

    /** Class name of the DataStax driver 4 duration value ({@code com.datastax.oss.driver.api.core.data.CqlDuration}). */
    private static final String DRIVER4_DURATION_CLASS_NAME = "com.datastax.oss.driver.api.core.data.CqlDuration";

    /** Class name of the DataStax driver 3 duration value ({@code com.datastax.driver.core.Duration}). */
    private static final String DRIVER3_DURATION_CLASS_NAME = "com.datastax.driver.core.Duration";

    /** Prefix of the set-operation message; the rejected keyword (UNION, UNION ALL, INTERSECT, EXCEPT or MINUS) follows it. */
    private static final String MSG_SET_OPERATION_NOT_SUPPORTED_PREFIX = "Cassandra CQL does not support ";

    private static final String MSG_SET_OPERATION_NOT_SUPPORTED_SUFFIX = " (set operations combining SELECT results); run each SELECT separately and combine the results in the application";

    /**
     * The reserved CQL keywords in lower case: Cassandra 5.0's ({@code org/apache/cassandra/cql3/reserved_keywords.txt}) and
     * {@code default}, {@code mbean}, {@code mbeans}, {@code replace} and {@code unset}, which only the DataStax driver's own
     * list adds. Left out are {@code null}, {@code nan} and {@code infinity}, which are also literal values
     * ({@code SELECT NULL FROM t} parses), so a bare one may be meant as a literal. Where a keyword is reserved, an unquoted
     * column or table name spelling it (in any case) is a syntax error. Where it is not, quoting it is harmless: the quoted
     * lower-case name denotes the same column or table as the unquoted one. Non-reserved keywords such as {@code group},
     * {@code value}, {@code key} or {@code ttl} are valid names.
     */
    private static final String[][] RESERVED_CQL_KEYWORDS = indexKeywords("add", "allow", "alter", "and", "apply", "asc", "authorize", "batch", "begin", "by",
            "columnfamily", "create", "default", "delete", "desc", "describe", "drop", "entries", "execute", "from", "full", "grant", "if", "in", "index",
            "insert", "into", "is", "keyspace", "limit", "materialized", "mbean", "mbeans", "modify", "norecursive", "not", "of", "on", "or", "order",
            "primary", "rename", "replace", "revoke", "schema", "select", "set", "table", "to", "token", "truncate", "unlogged", "unset", "update", "use",
            "using", "view", "where", "with");

    private static String[][] indexKeywords(final String... keywords) {
        final String[][] byInitial = new String[26][];

        for (final String keyword : keywords) {
            final int initial = keyword.charAt(0) - 'a';
            final String[] previous = byInitial[initial];
            final String[] group = previous == null ? new String[1] : Arrays.copyOf(previous, previous.length + 1);
            group[group.length - 1] = keyword;
            byInitial[initial] = group;
        }

        return byInitial;
    }

    // ClassValue releases cached metadata with its entity class. A global Class-keyed map kept application class
    // loaders reachable after redeployment. Only a boolean per naming policy is needed.
    private static final ClassValue<AtomicReferenceArray<Boolean>> RESERVED_KEYWORD_SELECT_COLUMN_POOL = new ClassValue<>() {
        @Override
        protected AtomicReferenceArray<Boolean> computeValue(final Class<?> type) {
            return new AtomicReferenceArray<>(NamingPolicy.values().length);
        }
    };

    /** Length of the {@code " AS "} separator the parent builder renders before a SELECT alias. */
    private static final int SPACE_AS_SPACE_LENGTH = 4;

    /** CQL constant for a NaN {@code double}/{@code float} value. */
    private static final String CQL_NAN = "NaN";

    /** CQL constant for a positive infinite {@code double}/{@code float} value. */
    private static final String CQL_INFINITY = "Infinity";

    /** CQL constant for a negative infinite {@code double}/{@code float} value. */
    private static final String CQL_NEGATIVE_INFINITY = "-Infinity";

    /** Lower-case hex formatter for inlined CQL blob literals ({@code 0x0102ff}). */
    private static final HexFormat HEX_FORMAT = HexFormat.of();

    /** Pre-rendered {@code " IF "} separator emitted before a conditional IF expression. */
    static final char[] _SPACE_IF_SPACE = " IF ".toCharArray();

    /** Pre-rendered {@code " IF EXISTS"} clause for conditional UPDATE/DELETE statements. */
    static final String SPACE_IF_EXISTS = " IF EXISTS";

    /** Pre-rendered {@code " IF NOT EXISTS"} clause for conditional INSERT statements. */
    static final String SPACE_IF_NOT_EXISTS = " IF NOT EXISTS";

    /** Pre-rendered {@code " ALLOW FILTERING"} clause for SELECT statements. */
    static final char[] _SPACE_ALLOW_FILTERING = " ALLOW FILTERING".toCharArray();

    private boolean _ttlSpecified;

    private boolean _timestampSpecified;

    private boolean _ifClauseSpecified;

    private boolean _renderingIfCondition;

    private int _conditionDepth;

    private boolean _allowFilteringSpecified;

    private Set<String> _assignedColumns = Set.of();
    private Set<String> _additionalKeyColumns = Set.of();
    private boolean _renderingSet;
    private boolean _renderingExpression;
    private boolean _renderingSelectItem;
    private int _inlineAliasEnd = -1; // where the select item ends whose inline alias the parent did not find, or -1

    /**
     * Constructs a new CqlBuilder with the specified dialect (naming policy + parameter style).
     *
     * @param sqlDialect the dialect for this builder; {@code null} is accepted and, as in the parent builder, treated as
     *        an all-defaults dialect ({@code SNAKE_CASE} naming, {@code PARAMETERIZED_SQL} parameter style)
     * @throws IllegalArgumentException if {@code sqlDialect} specifies backtick identifier quoting or a relational (non-CQL)
     *         SQL product such as MySQL, MariaDB, PostgreSQL, SQL Server, Oracle, DB2, H2, or SQLite; CQL-compatible
     *         products such as ScyllaDB or Amazon Keyspaces are accepted, and a product name with a word (delimited by
     *         non-alphanumerics) "cassandra", "scylla", "keyspaces" or "astra", optionally followed by "db" and digits
     *         (ignoring case), is accepted even if it also contains a relational product's name (such as
     *         {@code "ScyllaDB/H2"} or {@code "ScyllaDB-mysql"}; {@code "Pastrami-H2"} is still rejected). Such a name
     *         selects no relational rendering: the statements are the plain CQL built for a dialect naming no product, and
     *         {@link #sqlDialect()} of this builder then returns {@code sqlDialect} without its product info
     */
    protected CqlBuilder(final SqlDialect sqlDialect) {
        super(validateCqlDialect(sqlDialect));
    }

    /**
     * Constructs a CqlBuilder for a dialect that {@code validateCqlDialect} has already returned.
     *
     * <p>WHY: every {@link Dsl} validates its (immutable) dialect once when it is created, so re-running the product-name
     * checks for each builder the {@code Dsl} hands out only added work to every statement (about twice the build time for a
     * dialect carrying a {@code ProductInfo}). Only {@link Dsl} calls this; the protected constructor still validates.</p>
     *
     * @param preValidatedDialect a dialect returned by {@code validateCqlDialect}
     * @param alreadyValidated marker distinguishing this constructor; always {@code true}
     */
    private CqlBuilder(final SqlDialect preValidatedDialect, @SuppressWarnings("unused") final boolean alreadyValidated) {
        super(preValidatedDialect);
    }

    /**
     * Checks that {@code sqlDialect} can describe a CQL statement and returns the dialect the parent builder is to render
     * with: {@code sqlDialect} itself, or, for an accepted CQL product name that also contains a relational product's name,
     * a copy of it without the product info.
     *
     * @param sqlDialect the caller's dialect; may be {@code null}
     * @return the dialect to construct the parent builder with ({@code null} for {@code null})
     * @throws IllegalArgumentException if {@code sqlDialect} specifies backtick identifier quoting or a relational product
     */
    private static SqlDialect validateCqlDialect(final SqlDialect sqlDialect) throws IllegalArgumentException {
        if (sqlDialect != null) {
            if (sqlDialect.identifierQuote() == SqlDialect.IdentifierQuote.BACKTICK) {
                throw new IllegalArgumentException("Cassandra CQL does not support backtick identifier quoting");
            }

            // WHY: reject only products the parent builder is known to render a non-CQL SQL flavour for. A
            // "must contain 'cassandra'" rule also rejected CQL-compatible products (ScyllaDB, Amazon Keyspaces,
            // DataStax Astra) that worked before; any product not recognised as a relational SQL database is accepted.
            final SqlDialect.ProductInfo productInfo = sqlDialect.productInfo();

            if (productInfo != null && (productInfo.isMySQL() || productInfo.isMariaDB() || productInfo.isPostgreSQL() || productInfo.isSQLServer()
                    || productInfo.isOracle() || productInfo.isDB2() || productInfo.isH2() || productInfo.isSQLite())) {
                // WHY: the ProductInfo.isXxx() checks only look for a product's name inside the text (a whole word for "h2" and
                // "db2", any substring for the others), so a CQL product name that merely contains one ("ScyllaDB-mysql") matches
                // too. A name naming a CQL product is accepted.
                if (!isCqlProductName(productInfo.name())) {
                    throw new IllegalArgumentException("Cassandra CQL does not support non-CQL SQL product dialect: " + productInfo.name());
                }

                // WHY: the parent builder chooses its SQL flavour by the same matches, so an accepted name was still
                // rendered as the relational product it contains: "ScyllaDB-mysql" quoted SELECT aliases with backticks,
                // "Astra DB2" rendered limit(n) as FETCH FIRST n ROWS ONLY, "Cassandra on SQL Server" inlined booleans as 1/0 and
                // rejected limit(n) without ORDER BY, "ScyllaDB/H2" read raw text by H2's lexical rules. None of that is CQL.
                // The parent reads the product info for nothing else, so it gets the dialect without it and renders exactly
                // what it renders for a dialect naming no product.
                return sqlDialect.toBuilder().productInfo(null).build();
            }
        }

        return sqlDialect;
    }

    /**
     * A word of a product name (delimited by anything but an ASCII letter or digit) naming a CQL-speaking product whose
     * dialect is accepted whatever else the name contains (see {@code validateCqlDialect}): {@code cassandra}, {@code scylla},
     * {@code keyspaces} or {@code astra}, optionally followed by {@code db} and a version number ({@code ScyllaDB},
     * {@code Cassandra4}, {@code AstraDB}), ignoring case. A whole word, not a substring, so that "Pastrami-H2" is not
     * taken for Astra.
     */
    private static final Pattern CQL_PRODUCT_NAME_WORD = Pattern.compile("(?<![A-Za-z0-9])(?:cassandra|scylla|keyspaces|astra)(?:db)?[0-9]*(?![A-Za-z0-9])",
            Pattern.CASE_INSENSITIVE);

    private static boolean isCqlProductName(final String productName) {
        return productName != null && CQL_PRODUCT_NAME_WORD.matcher(productName).find();
    }

    /**
     * Checks record mappings before selecting their columns or reading their component values.
     *
     * @param entityClass table or value type
     * @throws IllegalStateException if the builder is closed
     * @throws IllegalArgumentException if record components share a bean property or backing field
     */
    @Override
    protected void setEntityClass(final Class<?> entityClass) {
        if (entityClass != null && entityClass.isRecord() && Beans.isBeanClass(entityClass)) {
            assertNotClosed();
            CqlColumns.of(entityClass);
        }
        super.setEntityClass(entityClass);
    }

    /**
     * Sets the target table for an INSERT or batch INSERT statement.
     *
     * @param tableName one table name, optionally keyspace-qualified
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if the builder is closed, the operation is not INSERT, no columns or values have
     *         been staged, or CQL was already emitted (for example
     *         by a previous {@code into(...)} call)
     * @throws IllegalArgumentException if {@code tableName} is not exactly one CQL table reference, a staged column
     *         name (as rendered, so after any {@code @Column} mapping) is blank, contains a CQL comment token, or ends
     *         inside an unclosed string literal, quoted identifier or {@code $$} string, or contains a {@code ;} outside quotes
     *         and comments, two staged properties map to the same column, a staged column names a
     *         sub-entity property of the entity class or a path below one, or a batch INSERT row is empty or does not expose the
     *         same property names as its first row
     */
    @Override
    public CqlBuilder into(final String tableName) throws IllegalStateException, IllegalArgumentException {
        final boolean isBatchInsert = checkCanAppendCqlInto();

        checkCqlTableReference(tableName, cs.tableName);

        // WHY: a reserved CQL keyword used as a keyspace or table name ("order") is a syntax error unquoted; render it quoted.
        final String tableReference = quoteReservedKeywordsInTableReference(tableName);

        if (!isBatchInsert) {
            // The parent rejects sub-entity columns here itself.
            CqlColumns.checkDistinct(_entityClass, _namingPolicy, N.notEmpty(_props) ? _props.keySet() : _propOrColumnNames, Set.of());
            return super.into(tableReference);
        }

        final String normalizedTableName = tableReference.trim();

        final Map<String, Object> firstProps = _propsList.iterator().next();

        if (N.isEmpty(firstProps)) {
            throw new IllegalArgumentException("Batch insert rows must contain at least one property");
        }

        final Collection<String> insertColumnNames = firstProps.keySet();
        CqlColumns.checkDistinct(_entityClass, _namingPolicy, insertColumnNames, Set.of());
        checkBatchInsertTargets(insertColumnNames);
        int validationRowIndex = 0;

        for (final Map<String, Object> props : _propsList) {
            if (props == null || !insertColumnNames.equals(props.keySet())) {
                throw new IllegalArgumentException(
                        "Batch insert row " + validationRowIndex + " must expose the same property names as row 0: " + insertColumnNames);
            }

            validationRowIndex++;
        }

        // Rendered atomically, like the parent builder's single-row INSERT: a column name or an inlined literal
        // can still be rejected after "BEGIN BATCH ..." has been emitted, and without the checkpoint the
        // truncated batch would stay in the buffer and be returned by a later build().
        return mutateAtomically(() -> {
            _tableName = normalizedTableName;
            _sb.append("BEGIN BATCH");

            int rowIndex = 0;
            String rowPrefix = null;

            for (final Map<String, Object> props : _propsList) {
                if (rowPrefix == null) {
                    final int rowPrefixStart = _sb.length();

                    _sb.append(" INSERT INTO ").append(normalizedTableName).append(" (");

                    int columnIndex = 0;

                    for (final String columnName : insertColumnNames) {
                        if (columnIndex++ > 0) {
                            _sb.append(", ");
                        }

                        appendColumnName(columnName);
                    }

                    _sb.append(") VALUES (");
                    rowPrefix = _sb.substring(rowPrefixStart);
                } else {
                    // WHY: every row has the same table and column list (validated above), so the first row's
                    // " INSERT INTO t (cols) VALUES (" text is repeated: rendering each column again per row (mapping lookup,
                    // naming conversion, fragment checks, keyword quoting) dominated a batch: a 2,000-row, 10-column PSC
                    // batch renders two to four times faster without it (NSC about 1.7 times), with identical text.
                    _sb.append(rowPrefix);
                }

                appendInsertProps(props, insertColumnNames, rowIndex++);
                _sb.append(");");
            }

            _sb.append(" APPLY BATCH");
        });
    }

    /**
     * Applies the parent builder's (private) single-row rule to a batch row: a sub-entity property expands to all the columns of
     * the sub-entity's own table, so the column list would no longer match VALUES. A path below a self-referencing or
     * {@code @NonColumn} bean property, which the parent lets through, is rejected too: INSERT accepts no dotted column.
     *
     * @throws IllegalArgumentException if a name is a sub-entity property of the current entity or a path below one
     */
    private void checkBatchInsertTargets(final Collection<String> columnNames) throws IllegalArgumentException {
        if (!hasSubEntityProperties()) {
            return;
        }

        for (final String columnName : columnNames) {
            final int dot = columnName == null ? -1 : columnName.indexOf('.');

            if (namesSubEntityProperty(columnName) || (dot > 0 && namesSubEntityProperty(columnName.substring(0, dot)))) {
                throw new IllegalArgumentException("INSERT cannot target the sub-entity property '" + columnName
                        + "': its columns belong to the sub-entity's table. Insert plain columns of the target table instead");
            }
        }
    }

    private boolean hasSubEntityProperties() {
        return _entityInfo != null && N.notEmpty(_entityInfo.subEntityPropNameList);
    }

    /**
     * @throws IllegalArgumentException if {@code name} is a sub-entity property of the current entity: it stands for several
     *         columns of the sub-entity's own table
     */
    private void checkNotSubEntity(final String name) throws IllegalArgumentException {
        if (namesSubEntityProperty(name)) {
            throw new IllegalArgumentException("Column '" + name + "' names a sub-entity. Use a scalar property path instead");
        }
    }

    /** Whether {@code name} is a sub-entity property of the current entity, which renders as the list of the sub-entity's columns. */
    private boolean namesSubEntityProperty(final String name) {
        if (name == null || !hasSubEntityProperties()) {
            return false;
        }

        final String stripped = CqlColumns.stripPadding(name);

        if (_propColumnNameMap != null && _propColumnNameMap.containsKey(stripped)) {
            return false;
        }

        final PropInfo propInfo = _entityInfo.getPropInfo(stripped);

        return propInfo != null && propInfo.isSubEntity;
    }

    /**
     * Sets the target table for an INSERT or batch INSERT statement using an entity class; the table name is
     * derived from the entity class per the builder's naming policy (or its {@code @Table} annotation).
     *
     * <p>Overridden so that the call is routed through {@link #into(String)}: the parent SQL builder renders this
     * overload directly, which would bypass the single-table check and render a batch INSERT as SQL's multi-row
     * {@code VALUES (...), (...)} form that Cassandra CQL does not support.</p>
     *
     * @param entityClass the entity class representing the target table
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if the builder is closed, the operation is not INSERT, no columns or values have
     *         been staged, or CQL was already emitted (for example
     *         by a previous {@code into(...)} call)
     * @throws IllegalArgumentException if {@code entityClass} is {@code null}, the derived table name is not exactly
     *         one CQL table reference, a staged column name (as rendered, so after any {@code @Column} mapping) is blank,
     *         contains a CQL comment token, ends inside an unclosed string literal, quoted identifier or {@code $$}
     *         string, or contains a {@code ;} outside quotes and comments, two staged properties map to the
     *         same column, a staged column names a sub-entity property of {@code entityClass} or a path below one, or a batch
     *         INSERT row is empty or does not expose the same property names as its first row
     * @see #into(String)
     */
    @Override
    public CqlBuilder into(final Class<?> entityClass) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendCqlInto();
        N.checkArgNotNull(entityClass, cs.entityClass);

        return into(getTableName(entityClass, _namingPolicy), entityClass);
    }

    /**
     * Sets the target table for an INSERT or batch INSERT statement and associates it with an entity class for
     * property mapping. Installing the entity mapping and rendering the statement are atomic; if rendering fails,
     * neither the mapping nor a partial statement is retained.
     *
     * <p>Overridden so that the call is routed through {@link #into(String)}: the parent SQL builder renders this
     * overload directly, which would bypass the single-table check and render a batch INSERT as SQL's multi-row
     * {@code VALUES (...), (...)} form that Cassandra CQL does not support.</p>
     *
     * @param tableName one table name, optionally keyspace-qualified
     * @param entityClass the entity class for property mapping (may be {@code null}, in which case no entity-class
     *        association is performed)
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if the builder is closed, the operation is not INSERT, no columns or values have
     *         been staged, or CQL was already emitted (for example
     *         by a previous {@code into(...)} call)
     * @throws IllegalArgumentException if {@code tableName} is not exactly one CQL table reference, a staged column
     *         name (as rendered, so after any {@code @Column} mapping) is blank, contains a CQL comment token, or ends
     *         inside an unclosed string literal, quoted identifier or {@code $$} string, or contains a {@code ;} outside quotes
     *         and comments, two staged properties map to the same column, a staged column names a
     *         sub-entity property of the entity class or a path below one, or a batch INSERT row is empty or does not expose the
     *         same property names as its first row
     * @see #into(String)
     */
    @Override
    public CqlBuilder into(final String tableName, final Class<?> entityClass) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendCqlInto();
        checkCqlTableReference(tableName, cs.tableName);

        return mutateAtomically(() -> {
            if (entityClass != null) {
                setEntityClass(entityClass);
            }

            into(tableName);
        });
    }

    /**
     * Validates the structural preconditions of an {@code into(...)} call before its table argument is checked.
     * For a non-batch INSERT this mirrors the parent builder's own (private) {@code into(...)} state checks, which
     * would otherwise run only after this class has validated the table name (so a closed or non-INSERT builder still
     * reports {@code IllegalStateException} first); the parent repeats them harmlessly when {@link #into(String)} delegates.
     *
     * @return {@code true} if this builder holds batch-INSERT rows (staged by {@code batchInsert(...)})
     * @throws IllegalStateException if this builder is closed, the operation is not INSERT, no columns or values have
     *         been staged, or CQL was already emitted
     */
    private boolean checkCanAppendCqlInto() throws IllegalStateException {
        assertNotClosed();

        if (N.notEmpty(_propsList)) {
            if (_op != OperationType.ADD) {
                throw new IllegalStateException("Invalid operation for batch insert: " + opCqlKeyword());
            }

            if (!_sb.isEmpty()) {
                throw new IllegalStateException("into() can only be called once and before any other CQL-emitting method");
            }

            return true;
        }

        if (_op != OperationType.ADD) {
            throw new IllegalStateException(
                    "Invalid operation for into(): " + opCqlKeyword() + ". Expected INSERT; Cassandra CQL does not support INSERT ... SELECT");
        }

        if (N.isEmpty(_propOrColumnNames) && N.isEmpty(_props)) {
            throw new IllegalStateException("Column names must be set by insert() before calling into()");
        }

        if (!_sb.isEmpty()) {
            throw new IllegalStateException("into() must be called before from() and any other CQL-emitting method, and can only be called once");
        }

        return false;
    }

    /**
     * Returns a string of {@code count} question-mark ({@code ?}) placeholders separated by
     * {@code ", "}.
     *
     * <p>This utility is intended for IN clauses or VALUES lists whose parameter count is
     * known only at runtime; for {@code count == 0} an empty string is returned.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Generate placeholders for batch insert
     * String placeholders = CqlBuilder.repeatPlaceholders(3);
     * // Result: "?, ?, ?"
     *
     * // Use in CQL construction
     * String cql = "SELECT * FROM users WHERE id IN (" + CqlBuilder.repeatPlaceholders(5) + ")";
     * // Result: "SELECT * FROM users WHERE id IN (?, ?, ?, ?, ?)"
     *
     * // For VALUES clause
     * String insertCql = "INSERT INTO users (id, name, email) VALUES (" + CqlBuilder.repeatPlaceholders(3) + ")";
     * // Result: "INSERT INTO users (id, name, email) VALUES (?, ?, ?)"
     * }</pre>
     *
     * @param count the number of question marks to repeat (must be non-negative)
     * @return a string containing {@code count} question marks separated by {@code ", "}
     * @throws IllegalArgumentException if {@code count} is negative
     */
    @Beta
    public static String repeatPlaceholders(final int count) throws IllegalArgumentException {
        N.checkArgNotNegative(count, cs.count);

        return QueryUtil.placeholders(count);
    }

    /**
     * Generates a string of comma-separated question mark placeholders.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String placeholders = CqlBuilder.repeatQM(3);
     * // returns "?, ?, ?"
     *
     * String single = CqlBuilder.repeatQM(1);
     * // returns "?"
     *
     * // Edge case: zero placeholders yields an empty string
     * String none = CqlBuilder.repeatQM(0);
     * // returns ""
     *
     * // Negative count is rejected
     * CqlBuilder.repeatQM(-1);
     * // throws IllegalArgumentException
     * }</pre>
     *
     * @param count the number of placeholders to generate (must be non-negative)
     * @return a comma-separated string of {@code count} question mark placeholders
     * @throws IllegalArgumentException if {@code count} is negative
     * @deprecated Use {@link #repeatPlaceholders(int)} instead.
     */
    @Beta
    @Deprecated
    public static String repeatQM(final int count) throws IllegalArgumentException {
        return repeatPlaceholders(count);
    }

    /**
     * Adds a USING TTL clause to the CQL statement with the specified TTL value.
     *
     * <p>The TTL (Time To Live) clause specifies how long the data should be stored
     * before it expires and is automatically deleted by Cassandra. This is particularly
     * useful for INSERT and UPDATE operations where you want to set an expiration time
     * for the data.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Insert with TTL of 3600 seconds (1 hour)
     * String insertCql = PSC.insert("name", "email")
     *                 .into("users")
     *                 .usingTTL(3600)
     *                 .build().query();
     * // Output: INSERT INTO users (name, email) VALUES (?, ?) USING TTL 3600
     *
     * // Update with TTL
     * String updateCql = PSC.update("users")
     *                 .set("status")
     *                 .where(Filters.eq("id", 123))
     *                 .usingTTL(7200)
     *                 .build().query();
     * // Output: UPDATE users USING TTL 7200 SET status = ? WHERE id = ?
     * }</pre>
     *
     * @param ttl the TTL value in seconds
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the table has not been specified, this builder
     *         represents a SELECT or DELETE statement, TTL was already specified, or this is an UPDATE statement whose
     *         {@code set(...)} columns have not been specified
     * @throws IllegalArgumentException if {@code ttl} is negative
     */
    public CqlBuilder usingTTL(final long ttl) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendUsingOption(TTL);
        N.checkArgNotNegative(ttl, cs.ttl);

        return usingTTL(String.valueOf(ttl));
    }

    /**
     * Adds a USING TTL clause to the CQL statement with the specified TTL value as a string.
     *
     * <p>The TTL (Time To Live) clause specifies how long the data should be stored
     * before it expires and is automatically deleted by Cassandra. This overload accepts
     * a string parameter, which can be useful for dynamic TTL values or when integrating
     * with external configuration systems.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Insert with TTL from configuration
     * String ttlConfig = "7200";  // 2 hours
     * String insertCql = PSC.insert("name", "email")
     *                 .into("users")
     *                 .usingTTL(ttlConfig)
     *                 .build().query();
     * // Output: INSERT INTO users (name, email) VALUES (?, ?) USING TTL 7200
     *
     * // Update with dynamic TTL
     * String dynamicTTL = String.valueOf(java.time.Duration.ofHours(1).toSeconds());
     * String updateCql = PSC.update("users")
     *                 .set("status")
     *                 .where(Filters.eq("id", 123))
     *                 .usingTTL(dynamicTTL)
     *                 .build().query();
     * }</pre>
     *
     * <p>The value of a bind marker given here is not part of the {@code parameters()} of the built query. Supply it
     * yourself at the marker's position: before the {@code SET} values of an UPDATE, after the {@code VALUES} of an
     * INSERT, and once after each row's values in a batch INSERT.</p>
     *
     * <p>The string is appended as-is into the generated CQL (typically an integer number of seconds, a bind marker
     * {@code ?}, or a named parameter such as {@code :ttl}). If it ends inside an unterminated {@code --} or {@code //}
     * line comment, a line break is emitted right after it so the comment does not swallow the clauses that follow
     * (for a batch INSERT, the remaining rows and {@code APPLY BATCH}). A value that ends inside an unclosed
     * <code>/*</code> block comment, {@code '...'} string literal, {@code "..."} quoted identifier or {@code $$...$$}
     * string cannot be repaired that way and is rejected. Comment tokens inside quotes, closed comments and quotes, and
     * newline-terminated line comments are rendered as given.</p>
     *
     * @param ttl the TTL value as a string (should represent seconds)
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the table has not been specified, this builder
     *         represents a SELECT or DELETE statement, TTL was already specified, or this is an UPDATE statement whose
     *         {@code set(...)} columns have not been specified
     * @throws IllegalArgumentException if {@code ttl} is {@code null}, empty, or blank, contains nothing but comments,
     *         ends inside an unclosed CQL block comment, string literal, quoted identifier or {@code $$} string, or contains
     *         a {@code ;} (statement separator) outside quotes and comments
     * @see #usingTTL(long)
     */
    public CqlBuilder usingTTL(final String ttl) throws IllegalStateException, IllegalArgumentException {
        appendUsingOption(TTL, ttl);

        return this;
    }

    /**
     * Adds a USING TIMESTAMP clause to the CQL statement with the specified timestamp from a Date object.
     *
     * <p>The TIMESTAMP clause allows you to specify the exact timestamp for the operation in microseconds
     * since the Unix epoch. This is particularly useful for controlling the order of operations or
     * when importing historical data into Cassandra.</p>
     *
     * <p>Ordinary {@link Date} values have millisecond precision. A {@link java.sql.Timestamp} retains its
     * microsecond fraction. Any smaller fraction is rounded down to the preceding microsecond.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Date specificTime = new Date(System.currentTimeMillis() - 86400000);   // 24 hours ago
     * String cql = PSC.insert("id", "data")
     *                 .into("events")
     *                 .usingTimestamp(specificTime)
     *                 .build().query();
     * // Output: INSERT INTO events (id, data) VALUES (?, ?) USING TIMESTAMP <microseconds>
     * }</pre>
     *
     * @param timestamp the timestamp as a Date object
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the table has not been specified, this builder
     *         represents a SELECT statement, a timestamp was already specified, an IF clause was already specified, or
     *         this is an UPDATE statement whose {@code set(...)} columns have not been specified
     * @throws IllegalArgumentException if timestamp is null
     * @throws ArithmeticException if the timestamp in microseconds overflows a {@code long}
     * @see #usingTimestamp(long)
     * @see #usingTimestampMicros(long)
     * @see #usingTimestamp(String)
     */
    public CqlBuilder usingTimestamp(final Date timestamp) throws IllegalStateException, IllegalArgumentException, ArithmeticException {
        checkCanAppendUsingOption(TIMESTAMP);
        N.checkArgNotNull(timestamp, cs.timestamp);

        if (timestamp instanceof final java.sql.Timestamp precise) {
            final Instant instant = precise.toInstant();
            final long seconds = instant.getEpochSecond();
            final int micros = instant.getNano() / 1000;

            // For instants near Long.MIN_VALUE microseconds, multiplying the negative seconds alone can overflow
            // even when the final result fits. Start one second closer to zero and subtract the remaining fraction.
            return usingTimestampMicros(seconds < 0 ? Math.addExact(Math.multiplyExact(seconds + 1, 1_000_000L), micros - 1_000_000L)
                    : Math.addExact(Math.multiplyExact(seconds, 1_000_000L), micros));
        }

        return usingTimestampMicros(Math.multiplyExact(timestamp.getTime(), 1000L));
    }

    /**
     * Adds a USING TIMESTAMP clause from a timestamp expressed in <strong>milliseconds</strong>.
     *
     * <p>The TIMESTAMP clause allows you to specify the exact timestamp for the operation in microseconds
     * since the Unix epoch. For compatibility with the conventional Java epoch unit, this overload accepts
     * milliseconds, converts them to microseconds, and delegates to {@link #usingTimestampMicros(long)}.
     * Call {@code usingTimestampMicros(long)} when the value is already in CQL's native unit.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long specificTime = System.currentTimeMillis() - 3600000;  // 1 hour ago
     * String updateCql = PSC.update("users")
     *                 .set("lastLogin")
     *                 .where(Filters.eq("id", 123))
     *                 .usingTimestamp(specificTime)
     *                 .build().query();
     * // Output: UPDATE users USING TIMESTAMP <microseconds> SET last_login = ? WHERE id = ?
     * }</pre>
     *
     * @param timestampMillis the timestamp in milliseconds since the Unix epoch; this value is multiplied by 1,000
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the table has not been specified, this builder
     *         represents a SELECT statement, a timestamp was already specified, an IF clause was already specified, or
     *         this is an UPDATE statement whose {@code set(...)} columns have not been specified
     * @throws ArithmeticException if {@code timestampMillis * 1000} overflows a {@code long}
     * @see #usingTimestamp(Date)
     * @see #usingTimestampMicros(long)
     * @see #usingTimestamp(String)
     */
    public CqlBuilder usingTimestamp(final long timestampMillis) throws IllegalStateException, ArithmeticException {
        checkCanAppendUsingOption(TIMESTAMP);
        return usingTimestampMicros(Math.multiplyExact(timestampMillis, 1000L));
    }

    /**
     * Adds a USING TIMESTAMP clause from a timestamp expressed in <strong>microseconds</strong>,
     * the unit required by CQL.
     *
     * <p>No unit conversion is performed.</p>
     *
     * <p><b>Usage Example:</b></p>
     * <pre>{@code
     * long timestampMicros = 1_725_000_000_123_456L;
     * String cql = PSC.insert("id", "data")
     *                 .into("events")
     *                 .usingTimestampMicros(timestampMicros)
     *                 .build().query();
     * // Output: INSERT INTO events (id, data) VALUES (?, ?) USING TIMESTAMP 1725000000123456
     * }</pre>
     *
     * @param timestampMicros the timestamp in microseconds since the Unix epoch
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the table has not been specified, this builder
     *         represents a SELECT statement, a timestamp was already specified, an IF clause was already specified, or
     *         this is an UPDATE statement whose {@code set(...)} columns have not been specified
     * @see #usingTimestamp(long)
     * @see #usingTimestamp(Date)
     * @see #usingTimestamp(String)
     */
    public CqlBuilder usingTimestampMicros(final long timestampMicros) throws IllegalStateException {
        return usingTimestamp(String.valueOf(timestampMicros));
    }

    /**
     * Adds a USING TIMESTAMP clause to the CQL statement with the specified timestamp as a string.
     *
     * <p>The TIMESTAMP clause allows you to specify the exact timestamp for the operation in microseconds
     * since the Unix epoch. This is useful for controlling the order of operations, importing historical
     * data, or ensuring consistent timestamps across multiple operations.</p>
     *
     * <p><b>Note:</b> The string is appended as-is into the generated CQL; no unit conversion is
     * performed here. The caller is responsible for supplying a value in microseconds (unlike the
     * {@link #usingTimestamp(long)} and {@link #usingTimestamp(Date)} overloads which convert
     * their arguments to microseconds). If the value ends inside an unterminated {@code --} or {@code //}
     * line comment, a line break is emitted right after it so the comment does not swallow the clauses that follow
     * (for a batch INSERT, the remaining rows and {@code APPLY BATCH}). A value that ends inside an unclosed
     * <code>/*</code> block comment, {@code '...'} string literal, {@code "..."} quoted identifier or {@code $$...$$}
     * string cannot be repaired that way and is rejected. Comment tokens inside quotes, closed comments and quotes, and
     * newline-terminated line comments are rendered as given.</p>
     *
     * <p>A bind marker ({@code ?} or a named one such as {@code :ts}) is also accepted. Its value is not part of the
     * {@code parameters()} of the built query. Supply it yourself at the marker's position: before the {@code SET} values
     * of an UPDATE, before the {@code WHERE} values of a DELETE, after the {@code VALUES} of an INSERT, and once after each
     * row's values in a batch INSERT.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Caller must supply microseconds when using this overload:
     * String timestamp = String.valueOf(System.currentTimeMillis() * 1000L);
     * String cql = PSC.insert("id", "name", "createdAt")
     *                 .into("users")
     *                 .usingTimestamp(timestamp)
     *                 .build().query();
     * // Output: INSERT INTO users (id, name, created_at) VALUES (?, ?, ?) USING TIMESTAMP <microseconds>
     * }</pre>
     *
     * @param timestamp the timestamp as a string (should represent microseconds since Unix epoch)
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the table has not been specified, this builder
     *         represents a SELECT statement, a timestamp was already specified, an IF clause was already specified
     *         (Cassandra does not allow a custom timestamp on a conditional write), or this is an UPDATE statement
     *         whose {@code set(...)} columns have not been specified
     * @throws IllegalArgumentException if {@code timestamp} is {@code null}, empty, or blank, contains nothing but
     *         comments, ends inside an unclosed CQL block comment, string literal, quoted identifier or {@code $$} string, or
     *         contains a {@code ;} (statement separator) outside quotes and comments
     * @see #usingTimestamp(Date)
     * @see #usingTimestamp(long)
     * @see #usingTimestampMicros(long)
     */
    public CqlBuilder usingTimestamp(final String timestamp) throws IllegalStateException, IllegalArgumentException {
        appendUsingOption(TIMESTAMP, timestamp);

        return this;
    }

    /**
     * @throws IllegalStateException if this builder is closed, the operation does not support the option, the option was already specified, a
     *         timestamp conflicts with an IF clause, or the table has not been specified
     */
    private void checkCanAppendUsingOption(final String optionName) throws IllegalStateException {
        assertNotClosed();
        checkNotRenderingSet();

        if (_op == OperationType.QUERY || TTL.equals(optionName) && _op == OperationType.DELETE) {
            throw new IllegalStateException("USING " + optionName + " is not valid for a " + opCqlKeyword() + " statement");
        }

        if (TTL.equals(optionName) ? _ttlSpecified : _timestampSpecified) {
            throw new IllegalStateException("USING " + optionName + " has already been specified");
        }

        if (TIMESTAMP.equals(optionName) && _ifClauseSpecified) {
            throw new IllegalStateException("USING TIMESTAMP can't be combined with an IF clause");
        }

        checkTableSpecified();
    }

    /**
     * @throws IllegalStateException if this builder is closed, its operation or staged clauses do not permit the option, or the table or
     *         required UPDATE columns have not been specified
     * @throws IllegalArgumentException if {@code optionValue} is null, empty, or blank, contains nothing but comments, ends
     *         inside an unclosed CQL block comment, string literal, quoted identifier or {@code $$} string, or contains a
     *         {@code ;} outside quotes and comments
     */
    private void appendUsingOption(final String optionName, final String optionValue) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendUsingOption(optionName);
        N.checkArgument(Strings.isNotBlank(optionValue), "'" + optionName + "' can't be null or blank");

        // The value is spliced into the CQL verbatim, so a comment or quote it leaves open would swallow everything
        // rendered after it: the next option's " AND ...", the SET/WHERE/IF tail of an UPDATE/DELETE, or the later rows
        // and "APPLY BATCH" of a batch INSERT (whose per-row scan would also skip the later rows' ';' and drop the next
        // option from them). An unterminated '--'/'//' line comment is repaired by ending the line right after the value
        // (once, here, so it also covers every per-row batch clause); an unclosed block comment, string literal, quoted
        // identifier or $$ string cannot be closed without changing the value's meaning, so it is rejected before
        // anything is written. Closed comments/quotes and newline-terminated line comments are left exactly as given.
        final String unclosed = unclosedConstructAtEnd(optionValue);

        if (unclosed != null) {
            throw new IllegalArgumentException("'" + optionName + "' value must not end inside an unclosed CQL " + unclosed + ": " + optionValue);
        }

        // A comment-only value ("// c", "/* c */") passes the blank check above but renders "USING TTL // c\n": an option
        // with no value, which Cassandra rejects with a syntax error far from the call that caused it.
        if (isBlankOutsideComments(optionValue)) {
            throw new IllegalArgumentException("'" + optionName + "' value must contain more than comments: " + optionValue);
        }

        if (containsTopLevelSemicolon(optionValue, 0, optionValue.length())) {
            throw new IllegalArgumentException("'" + optionName + "' value must not contain a ';' statement separator: " + optionValue);
        }

        final String renderedValue = endsInLineComment(optionValue) ? optionValue + '\n' : optionValue;

        // An update(entityClass) without an explicit set(...) yet renders only "UPDATE t SET " here and keeps its
        // implicit SET list pending: a later set(...) then replaces that list (as documented) instead of being appended
        // to it, and otherwise init(true) expands it when where()/build() finalizes the statement (see init). Every
        // other statement uses init(true), which also rejects an UPDATE that has no SET columns at all. update(mapEntityClass)
        // keeps the pending state too although its implicit list is empty (a Map entity class has no fixed columns): the
        // documented update(entityClass).usingTTL(...).set(...) chain must work, and init(true) rejects it if no set(...) follows.
        init(_op != OperationType.UPDATE || _setListStarted || (N.isEmpty(_propOrColumnNames) && !isMapEntityClass(_entityClass)));

        if (isBatchInsert()) {
            appendBatchClause(optionName + _SPACE + renderedValue, true);
        } else {
            final int insertionIndex = findUsingInsertionIndex(_sb);
            final String prefix = indexOfKeyword(_sb, "USING", insertionIndex) >= 0 ? " AND " : SPACE_USING;

            insertClause(insertionIndex, prefix + optionName + _SPACE + renderedValue);
        }

        markUsingOptionSpecified(optionName);
    }

    /** What {@link #unclosedConstructAtEnd(CharSequence)} reports for an unclosed block comment. */
    private static final String UNCLOSED_BLOCK_COMMENT = "block comment ('/*')";

    /** The select list of {@code select(mapEntityClass)}: a Map entity's columns are all the columns of its row. */
    private static final String ALL_COLUMNS = "*";

    /**
     * Returns a description of the CQL construct {@code cql} ends inside of and leaves unclosed (a block comment, a
     * {@code '...'} string literal, a {@code "..."} quoted identifier or a {@code $$...$$} string), or {@code null} if
     * every such construct is closed. Line comments are skipped to their line break, as in
     * {@link #endsInLineComment(CharSequence)}; an unterminated one is not reported here.
     */
    private static String unclosedConstructAtEnd(final CharSequence cql) {
        return unclosedConstructAtEnd(cql, 0, cql.length());
    }

    /**
     * {@link #unclosedConstructAtEnd(CharSequence)} for {@code cql[fromIndex, toIndex)}, read as if it were the whole text
     * (so a column just rendered into the live buffer is checked without copying it out).
     */
    private static String unclosedConstructAtEnd(final CharSequence cql, final int fromIndex, final int toIndex) {
        final int len = toIndex;

        for (int i = fromIndex; i < len; i++) {
            final char ch = cql.charAt(i);

            if (ch == '\'' || ch == '"') {
                final int end = findClosingCqlQuote(cql, i, len, ch);

                if (end < 0) {
                    return ch == '\'' ? "string literal (')" : "quoted identifier (\")";
                }

                i = end;
            } else if (ch == '$' && i + 1 < len && cql.charAt(i + 1) == '$') {
                final int closingIndex = indexOf(cql, "$$", i + 2, len);

                if (closingIndex < 0) {
                    return "dollar-quoted string ('$$')";
                }

                i = closingIndex + 1;
            } else if ((ch == '-' && i + 1 < len && cql.charAt(i + 1) == '-') || (ch == '/' && i + 1 < len && cql.charAt(i + 1) == '/')) {
                i = skipLineComment(cql, i, len);
            } else if (ch == '/' && i + 1 < len && cql.charAt(i + 1) == '*') {
                final int closingIndex = indexOf(cql, "*/", i + 2, len);

                if (closingIndex < 0) {
                    return UNCLOSED_BLOCK_COMMENT;
                }

                i = closingIndex + 1;
            }
        }

        return null;
    }

    /**
     * Returns {@code true} if {@code cql[fromIndex, toIndex)} contains a {@code ;} outside string literals, quoted
     * identifiers, {@code $$} strings and comments, i.e. a CQL statement separator.
     *
     * <p>WHY: a USING value, raw expression or column is spliced into the middle of one statement, and the driver executes one
     * statement per request. A {@code ;} there either splits the statement in two or, even at the end of the text (where a
     * {@code ;} terminating a whole statement would be valid CQL), puts whatever the builder renders after it (the next
     * operand, an IF, LIMIT or ALLOW FILTERING clause, the rest of the column list) behind a terminator, which Cassandra
     * rejects; whether anything follows depends on later builder calls, so the text is rejected whatever its position, not
     * only when it would be invalid. Worse, a batch INSERT is rewritten per row at every such
     * {@code ;} (see {@code appendBatchClause}): {@code usingTTL("5;")} or a column {@code "a;b"} put the next USING/IF
     * clause inside the value or the column list ({@code INSERT INTO t (a USING TTL 5;b) ...}). It is rejected before
     * anything is written, like an unclosed quote.</p>
     */
    private static boolean containsTopLevelSemicolon(final CharSequence cql, final int fromIndex, final int toIndex) {
        for (int i = fromIndex; i < toIndex; i++) {
            final int skippedTo = skipQuotedOrComment(cql, i, toIndex);

            if (skippedTo >= 0) {
                i = skippedTo;
            } else if (cql.charAt(i) == ';') {
                return true;
            }
        }

        return false;
    }

    /**
     * Returns {@code true} if {@code cql} holds nothing but whitespace and CQL comments ({@code --}/{@code //} line
     * comments and block comments, an unclosed one included). Any quoted literal, quoted identifier or {@code $$} string
     * counts as content.
     */
    private static boolean isBlankOutsideComments(final CharSequence cql) {
        final int len = cql.length();

        for (int i = 0; i < len; i++) {
            final char ch = cql.charAt(i);

            if ((ch == '-' && i + 1 < len && cql.charAt(i + 1) == '-') || (ch == '/' && i + 1 < len && cql.charAt(i + 1) == '/')) {
                i = skipLineComment(cql, i, len);
            } else if (ch == '/' && i + 1 < len && cql.charAt(i + 1) == '*') {
                i = skipBlockComment(cql, i, len);
            } else if (!Character.isWhitespace(ch)) {
                return false;
            }
        }

        return true;
    }

    private void markUsingOptionSpecified(final String optionName) {
        if (TTL.equals(optionName)) {
            _ttlSpecified = true;
        } else {
            _timestampSpecified = true;
        }
    }

    private int findUsingInsertionIndex(final CharSequence cql) {
        if (_op == OperationType.UPDATE) {
            final int setIndex = indexOfKeyword(cql, "SET", cql.length());

            if (setIndex >= 0) {
                return setIndex;
            }
        }

        int insertionIndex = cql.length();
        int clauseIndex = indexOfKeyword(cql, "WHERE", insertionIndex);

        if (clauseIndex >= 0) {
            insertionIndex = clauseIndex;
        }

        // For INSERT the CQL grammar is "... VALUES (...) [IF NOT EXISTS] [USING ...]": USING goes
        // after the IF clause, so only reposition before IF for UPDATE/DELETE.
        if (_op != OperationType.ADD) {
            clauseIndex = indexOfKeyword(cql, "IF", insertionIndex);

            if (clauseIndex >= 0) {
                insertionIndex = clauseIndex;
            }
        }

        return insertionIndex;
    }

    /**
     * @throws IllegalStateException if an INSERT, DELETE, or SELECT builder has no table name
     */
    private void checkTableSpecified() throws IllegalStateException {
        // SELECT/DELETE builders created with select(...)/delete(...) do not know their table until
        // from(...) is called; INSERT similarly needs into(...). Emitting a trailing clause earlier
        // lets the later FROM/INTO text land after that clause and creates malformed CQL.
        if ((_op == OperationType.ADD || _op == OperationType.DELETE || _op == OperationType.QUERY) && Strings.isBlank(_tableName)) {
            throw new IllegalStateException((_op == OperationType.ADD ? "into()" : "from()") + " must be called before appending a trailing clause to the "
                    + opCqlKeyword() + " statement");
        }
    }

    /**
     * @throws IllegalStateException if the current CQL has no WHERE clause
     */
    private void checkWhereSpecifiedForIfClause() throws IllegalStateException {
        if (indexOfKeyword(_sb, "WHERE", _sb.length()) < 0) {
            throw new IllegalStateException("where() must be called before appending an IF clause to the " + opCqlKeyword() + " statement");
        }
    }

    // The internal OperationType names (ADD/QUERY) are not CQL vocabulary; error messages use the
    // statement keyword the caller actually wrote, matching the sibling INSERT/SELECT/UPDATE/DELETE messages.
    private String opCqlKeyword() {
        if (_op == OperationType.ADD) {
            return "INSERT";
        } else if (_op == OperationType.QUERY) {
            return "SELECT";
        } else {
            return _op.name();
        }
    }

    /**
     * @throws IllegalStateException if an IF clause has already been appended
     */
    private void checkIfClauseNotSpecified() throws IllegalStateException {
        if (_ifClauseSpecified) {
            throw new IllegalStateException("An IF clause has already been specified");
        }
    }

    /**
     * @throws IllegalStateException if USING TIMESTAMP has already been appended
     */
    private void checkTimestampNotSpecifiedForIfClause() throws IllegalStateException {
        if (_timestampSpecified) {
            throw new IllegalStateException("An IF clause can't be combined with USING TIMESTAMP");
        }
    }

    /**
     * @throws IllegalStateException if this builder was closed by a terminal build operation
     */
    @Override
    protected void assertNotClosed() throws IllegalStateException {
        if (_sb == null) {
            throw new IllegalStateException("This CqlBuilder has been closed after build() was called. No further operation is supported");
        }
    }

    /**
     * Emits the leading statement keyword on first use, as the parent builder does, but rejects a column DELETE
     * (started by {@code delete(...)}) whose {@code from(...)} has not been called yet. When finalizing
     * ({@code setForUpdate == true}) an {@code update(entityClass)} statement whose USING clause was appended before any
     * {@code set(...)} call, the pending implicit SET list is rendered here.
     *
     * @param setForUpdate see the parent builder
     * @throws IllegalStateException if this builder is closed, a DELETE statement has no table yet, or the parent
     *         builder rejects the incomplete statement
     */
    @Override
    protected void init(final boolean setForUpdate) throws IllegalStateException {
        assertNotClosed();
        if (setForUpdate) {
            checkNotRenderingSet();
        }

        // The parent renders a not-yet-started DELETE as "DELETE FROM " + table. A delete(columns) builder has no
        // table until from(...) renders "DELETE <columns> FROM <table>", so where()/build() before from() would
        // otherwise silently drop the columns and emit "DELETE FROM null ...".
        if (_op == OperationType.DELETE && _sb.isEmpty() && Strings.isEmpty(_tableName)) {
            throw new IllegalStateException("from() must be called to specify the table before completing a DELETE statement");
        }

        // A USING clause appended to update(entityClass) before any set(...) renders "UPDATE t USING ... SET " and leaves
        // the implicit SET list pending (see appendUsingOption); expand it now, as the parent does for an UPDATE whose
        // prefix has not been rendered yet.
        if (setForUpdate && _op == OperationType.UPDATE && !_sb.isEmpty() && !_setListStarted) {
            if (N.notEmpty(_propOrColumnNames)) {
                set(_propOrColumnNames);
            } else if (isMapEntityClass(_entityClass)) {
                // update(mapEntityClass).usingTTL(...) without set(...): nothing to expand, and "UPDATE t USING ... SET " must
                // not be finalized as is. Same exception as an UPDATE whose prefix has not been rendered yet.
                throw new IllegalStateException("set() must be called to specify the columns to update before building an UPDATE statement");
            }
        }

        super.init(setForUpdate);
    }

    /**
     * Inlines {@code propValue} as a CQL literal. A {@code String} is quoted with CQL's doubled-quote escaping, a
     * {@link UUID} is rendered as a bare (unquoted) {@code uuid}/{@code timeuuid} literal, and an instant-valued
     * {@link Date} (including {@code java.sql.Timestamp}), {@link Calendar}, {@link Instant}, {@link OffsetDateTime} or
     * {@link ZonedDateTime} is rendered as a quoted ISO-8601 UTC {@code timestamp} literal with millisecond precision
     * (for example {@code '2023-11-14T22:13:20.123Z'}; a finer fraction is truncated, as a CQL {@code timestamp} stores
     * milliseconds and a bound value is truncated the same way), so the stored instant does not depend on the time zone
     * of the client or the Cassandra coordinator. That quoted form is used only when the UTC year is {@code 0001}..{@code 9999}:
     * Cassandra's timestamp parser rejects a signed or more-than-four-digit year ({@code '+10000-01-01T00:00:00Z'}) and the
     * year {@code 0000}, so an instant outside that range is rendered as the bare integer of milliseconds since the epoch
     * ({@code 253402300800000} for {@code +10000-01-01T00:00:00Z}), the other CQL {@code timestamp} literal form, which
     * Cassandra accepts for any representable value. A {@link LocalDateTime} has no zone: it is rendered as the instant it denotes in the JVM
     * default time zone, which is the instant the same value stores when bound as a parameter (the executors convert a
     * bound {@code LocalDateTime} in the JVM default zone). A {@link LocalTime} is rendered as a quoted CQL {@code time}
     * literal that always carries the seconds, as Cassandra's {@code hh:mm:ss[.fffffffff]} format requires ({@code '12:00:00'}
     * for {@code 12:00}; {@code '09:30:00.000001'} keeps its fraction). A {@code byte[]} is rendered as a CQL {@code blob} constant in lower-case hex
     * ({@code 0x01ff}; an empty array renders {@code 0x}), a {@link ByteBuffer} likewise from its remaining bytes
     * (its position is not changed), and an {@link InetAddress} as a quoted {@code inet} literal of its
     * {@link InetAddress#getHostAddress() host address} without an IPv6 scope suffix (for example {@code '127.0.0.1'}
     * or {@code 'fe80:0:0:0:0:0:0:1'} for {@code fe80::1%eth0}), matching the address bytes a bound value sends. A DataStax driver
     * duration ({@code com.datastax.oss.driver.api.core.data.CqlDuration} of driver 4 or {@code com.datastax.driver.core.Duration}
     * of driver 3) is rendered as a bare (unquoted) CQL {@code duration} literal in the drivers' standard format (for example
     * {@code 1h30m} or {@code -1y2mo3d}; a zero duration renders {@code 0s}). A {@code NaN} or infinite {@code Double} or
     * {@code Float}, or another floating-point {@code Number} whose text is {@code NaN}, {@code Infinity} or {@code -Infinity}
     * (such as {@code MutableDouble}, {@code MutableFloat}, {@code DoubleAdder} or {@code DoubleAccumulator}), is rendered as
     * the bare CQL constant {@code NaN}, {@code Infinity} or {@code -Infinity}, which Cassandra accepts for a {@code double}
     * or {@code float} column (the parent builder rejects these values, as SQL has no such literals). Every other value,
     * including {@code java.sql.Date} ({@code 'yyyy-mm-dd'}) and
     * {@code java.sql.Time} ({@code 'hh:mm:ss'}) in the JVM default time zone, is rendered by the parent builder.
     *
     * @param propValue the value to render into the CQL string
     * @throws IllegalStateException if this builder is closed
     * @throws IllegalArgumentException if {@code propValue} is a {@code Number} whose text is not a valid numeric literal
     *         (other than the non-finite constants above), or an instant-valued
     *         {@code java.time} value whose milliseconds since the epoch do not fit in a {@code long} (such as
     *         {@link Instant#MAX}), which no CQL {@code timestamp} can hold
     */
    @Override
    protected void setParameterForRawSql(final Object propValue) throws IllegalStateException, IllegalArgumentException {
        assertNotClosed();

        // CQL escapes a single quote inside a string literal by doubling it ('O''Brien'); a backslash is not an
        // escape character in CQL. Kept explicit so the CQL rendering does not depend on the parent's
        // (dialect-oriented) string-literal escaping.
        if (propValue instanceof final String str) {
            _sb.append('\'').append(Strings.replaceAll(str, "'", "''")).append('\'');
        } else if (propValue instanceof UUID) {
            // A CQL uuid/timeuuid literal is bare hex; the parent's fallback renders unknown types as a quoted
            // string, which Cassandra rejects for uuid columns ("Invalid STRING constant ... for type uuid").
            _sb.append(propValue.toString());
        } else if (propValue instanceof final Date date && !(date instanceof java.sql.Date) && !(date instanceof java.sql.Time)) {
            // Since abacus-query 4.9.5 the parent inlines a Date/Calendar as zone-less JVM-local wall-clock text
            // ('2023-11-14 14:13:20.123'). Cassandra reads a zone-less timestamp literal in the COORDINATOR's time zone,
            // so the stored instant shifted by the client/server offset. A CQL timestamp is an instant: render it in UTC.
            appendTimestampLiteral(Instant.ofEpochMilli(date.getTime()));
        } else if (propValue instanceof final Calendar calendar) {
            appendTimestampLiteral(Instant.ofEpochMilli(calendar.getTimeInMillis()));
        } else if (propValue instanceof final ZonedDateTime zonedDateTime) {
            // ZonedDateTime.toString() appends a "[region]" suffix, which Cassandra cannot parse as a timestamp.
            // Truncated to milliseconds (a CQL timestamp's precision; Cassandra and the driver's bound value both floor
            // the fraction), so the literal matches the documented millisecond form instead of carrying nanoseconds.
            appendTimestampLiteral(zonedDateTime.toInstant().truncatedTo(ChronoUnit.MILLIS));
        } else if (propValue instanceof final Instant instant) {
            // The parent inlines Instant.toString(), which carries up to nine fraction digits ('...20.123456789Z'). Cassandra
            // (verified on 5.0) accepts that and truncates it to the milliseconds a timestamp stores; render the same
            // millisecond UTC form as the other instant-valued types, which is also what a bound Instant stores.
            appendTimestampLiteral(instant.truncatedTo(ChronoUnit.MILLIS));
        } else if (propValue instanceof final OffsetDateTime offsetDateTime) {
            // The parent inlines OffsetDateTime.toString() ('...20.123456789+05:00'), which Cassandra also accepts and truncates;
            // the offset is folded into the UTC instant it denotes, for the same millisecond UTC form.
            appendTimestampLiteral(offsetDateTime.toInstant().truncatedTo(ChronoUnit.MILLIS));
        } else if (propValue instanceof final LocalDateTime localDateTime) {
            // WHY: the parent inlines LocalDateTime.toString(), zone-less text, which Cassandra reads in the COORDINATOR's time
            // zone, so the stored instant shifted by the client/server offset. A bound LocalDateTime is converted in the
            // JVM default zone (N.convert(localDateTime, Date.class) in the driver 3 executor), so the raw literal denotes the
            // same instant as the bound value: the wall-clock time read in the JVM default zone, rendered in UTC.
            appendTimestampLiteral(localDateTime.atZone(ZoneId.systemDefault()).toInstant().truncatedTo(ChronoUnit.MILLIS));
        } else if (propValue instanceof final LocalTime localTime) {
            // WHY: the parent inlines LocalTime.toString(), which leaves out zero seconds ('12:00' for 12:00, '00:00' for
            // midnight), and Cassandra's time literal requires them: "Unable to coerce '12:00' to a formatted time (long)"
            // (TimeType, format hh:mm:ss[.fffffffff], Cassandra 5.0). So every whole-minute LocalTime, the type driver 4 maps
            // to a time column, was rejected inlined although it binds fine. Add the seconds; any fraction is kept as rendered.
            final String time = localTime.toString();

            _sb.append('\'').append(time);

            if (time.length() == 5) { // "HH:mm": second and nano-of-second are both zero
                _sb.append(":00");
            }

            _sb.append('\'');
        } else if (propValue instanceof final byte[] bytes) {
            // The parent renders a byte[] as the quoted text '[1, 2]', which Cassandra rejects for a blob column.
            // A CQL blob constant is 0x followed by hex digits ("0x" alone is the empty blob).
            HEX_FORMAT.formatHex(_sb.append("0x"), bytes);
        } else if (propValue instanceof final ByteBuffer buffer) {
            // The parent renders a ByteBuffer as a quoted string ('' or a Base64 fragment, not its bytes), which Cassandra
            // rejects for a blob column. Render the remaining bytes like a byte[]; absolute reads leave the caller's
            // buffer position untouched, as binding the buffer would.
            appendBlobLiteral(buffer);
        } else if (propValue instanceof final InetAddress inetAddress) {
            // InetAddress.toString() renders "hostname/address" ('/127.0.0.1'), which Cassandra rejects for an inet
            // column; the literal must be the bare address text.
            // WHY: a scoped IPv6 host address ends in "%zone"; live Cassandra rejects an interface-name zone
            // ("Unable to make inet address from 'fe80:0:0:0:0:0:0:1%eth0'") and drops a numeric one, and a bound
            // InetAddress sends only the address bytes. Render the unscoped address so both forms store the same value.
            final String hostAddress = inetAddress.getHostAddress();
            final int zoneIndex = hostAddress.indexOf('%');

            _sb.append('\'').append(hostAddress, 0, zoneIndex < 0 ? hostAddress.length() : zoneIndex).append('\'');
        } else if (isDriverDuration(propValue)) {
            // WHY: the parent quotes a driver duration ('1h30m'), and Cassandra accepts a quoted constant only for
            // text/ascii/varchar/inet/date/time/timestamp columns: "Invalid STRING constant (1h30m) for "d" of type duration"
            // (Constants.Literal, Cassandra 5.0). A CQL duration constant is the bare text that both drivers' toString()
            // produce ("1h30m", "-1y2mo3d5s123ns"); a zero duration's toString() is "", which would leave "d = " behind.
            final String duration = propValue.toString();

            _sb.append(duration.isEmpty() ? "0s" : duration);
        } else {
            // WHY: the parent rejects NaN and infinite floating-point values ("NaN/Infinity has no portable SQL literal"), but
            // CQL has them: Cassandra 5.0 parses NaN, Infinity and -Infinity as float constants that type-check for double and
            // float columns (Constants.Literal.floatingPoint(..).prepare), the values a bound Double/Float would store.
            final String nonFiniteLiteral = propValue instanceof final Number number ? nonFiniteFloatingPointLiteral(number) : null;

            if (nonFiniteLiteral != null) {
                _sb.append(nonFiniteLiteral);
            } else {
                super.setParameterForRawSql(propValue);
            }
        }
    }

    /**
     * Returns the CQL constant ({@code NaN}, {@code Infinity} or {@code -Infinity}) of a non-finite floating-point
     * {@code number}, or {@code null} for any other number. A {@code Double} or {@code Float} is judged by its value. Any
     * other {@code Number} (a {@code MutableDouble}, {@code MutableFloat}, {@code DoubleAdder}, {@code DoubleAccumulator},
     * Guava {@code AtomicDouble}, ...) is judged by its text, which is what the parent would render and reject, confirmed by
     * its {@code doubleValue()}; so a {@code BigDecimal} or {@code BigInteger} beyond the {@code double} range (finite text,
     * infinite {@code doubleValue()}) is left to the parent.
     *
     * @param number the number to inspect
     * @return the non-finite CQL constant, or {@code null}
     */
    private static String nonFiniteFloatingPointLiteral(final Number number) {
        if (number instanceof Double || number instanceof Float) {
            final double value = number.doubleValue();

            return Double.isNaN(value) ? CQL_NAN
                    : value == Double.POSITIVE_INFINITY ? CQL_INFINITY : value == Double.NEGATIVE_INFINITY ? CQL_NEGATIVE_INFINITY : null;
        }

        // The JDK integral types and BigDecimal always have a finite decimal text; skip the toString() for them.
        if (number instanceof Integer || number instanceof Long || number instanceof Short || number instanceof Byte || number instanceof BigInteger
                || number instanceof BigDecimal) {
            return null;
        }

        final String text = number.toString();

        if (CQL_NAN.equals(text)) {
            return Double.isNaN(number.doubleValue()) ? CQL_NAN : null;
        } else if (CQL_INFINITY.equals(text)) {
            return number.doubleValue() == Double.POSITIVE_INFINITY ? CQL_INFINITY : null;
        } else if (CQL_NEGATIVE_INFINITY.equals(text)) {
            return number.doubleValue() == Double.NEGATIVE_INFINITY ? CQL_NEGATIVE_INFINITY : null;
        }

        return null;
    }

    /**
     * Tells whether {@code value} is a DataStax driver duration (driver 4 {@code CqlDuration} or driver 3 {@code Duration},
     * both final classes). Matched by class name, so this builder, which both executor generations share, depends on
     * neither driver.
     *
     * @param value the value to inspect; may be {@code null}
     * @return {@code true} if {@code value} is a driver 4 or driver 3 duration
     */
    private static boolean isDriverDuration(final Object value) {
        if (value == null) {
            return false;
        }

        final String className = value.getClass().getName();

        return DRIVER4_DURATION_CLASS_NAME.equals(className) || DRIVER3_DURATION_CLASS_NAME.equals(className);
    }

    /**
     * Appends {@code instant} as a CQL {@code timestamp} literal: the quoted ISO-8601 UTC form when its UTC year is
     * 0001..9999, otherwise the bare integer of milliseconds since the epoch.
     *
     * @param instant the instant, already truncated to milliseconds
     * @throws IllegalArgumentException if the instant's epoch milliseconds do not fit in a {@code long}
     */
    private void appendTimestampLiteral(final Instant instant) {
        // WHY: Instant.toString() renders a UTC year outside 0000-9999 with a sign and more than four digits
        // ('+10000-01-01T00:00:00Z', '-0001-01-01T00:00:00Z'), and Cassandra's timestamp parser rejects that, as it does the
        // unsigned year 0000 (its 'yyyy' is a year-of-era, which starts at 1): verified on 5.0, "Unable to parse a date/time
        // from '+10000-01-01T00:00:00Z'" / "... from '0000-01-01T00:00:00Z'". A CQL timestamp literal may also be the bare
        // integer of milliseconds since the epoch, which the same server accepted for the whole long range (253402300800000
        // and -62198755200000 round-trip), so render that form outside years 0001-9999: the raw CQL stays executable and
        // stores the same instant a bound value would. The year is judged on the epoch milliseconds, not through
        // atOffset(UTC).getYear(): Instant.MIN/MAX lie outside LocalDate's year range and that call throws DateTimeException.
        final long epochMillis;

        try {
            epochMillis = instant.toEpochMilli();
        } catch (final ArithmeticException e) {
            // Beyond the 64-bit millisecond range no CQL timestamp (and no bound value) can carry it.
            throw new IllegalArgumentException("Instant " + instant + " is out of the range of a CQL timestamp (milliseconds since the epoch as a long)", e);
        }

        if (epochMillis >= ISO_TIMESTAMP_LITERAL_MIN_EPOCH_MILLIS && epochMillis < ISO_TIMESTAMP_LITERAL_END_EPOCH_MILLIS) {
            _sb.append('\'').append(instant.toString()).append('\'');
        } else {
            _sb.append(epochMillis);
        }
    }

    /** {@code 0001-01-01T00:00:00Z}: the first instant Cassandra's quoted {@code yyyy-...} timestamp literal can express. */
    private static final long ISO_TIMESTAMP_LITERAL_MIN_EPOCH_MILLIS = LocalDateTime.of(1, 1, 1, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();

    /** {@code +10000-01-01T00:00:00Z}: the first instant past year 9999, which that literal can no longer express. */
    private static final long ISO_TIMESTAMP_LITERAL_END_EPOCH_MILLIS = LocalDateTime.of(10000, 1, 1, 0, 0).toInstant(ZoneOffset.UTC).toEpochMilli();

    private void appendBlobLiteral(final ByteBuffer buffer) {
        _sb.append("0x");

        final int position = buffer.position();
        final int limit = buffer.limit();

        if (buffer.hasArray()) {
            final int offset = buffer.arrayOffset();
            HEX_FORMAT.formatHex(_sb, buffer.array(), offset + position, offset + limit);
        } else {
            // Direct or read-only buffer: no accessible backing array.
            for (int i = position; i < limit; i++) {
                HEX_FORMAT.toHexDigits(_sb, buffer.get(i));
            }
        }
    }

    private void appendIfClause(final String ifClause) {
        if (isBatchInsert()) {
            appendBatchClause(ifClause, false);
            return;
        }

        // For INSERT the CQL grammar is "... VALUES (...) [IF NOT EXISTS] [USING ...]": the IF clause
        // must precede any USING clause already emitted.
        if (_op == OperationType.ADD) {
            final int usingIndex = indexOfKeyword(_sb, "USING", _sb.length());

            if (usingIndex >= 0) {
                insertClause(usingIndex, ifClause);
                return;
            }
        }

        _sb.append(ifClause);
    }

    /** Writes {@code clause}, which starts with a space, at {@code index} and keeps it apart from the text after it. */
    private void insertClause(final int index, final String clause) {
        final boolean touchesNextToken = index < _sb.length() && !Character.isWhitespace(_sb.charAt(index));
        _sb.insert(index, touchesNextToken ? clause + _SPACE : clause);
    }

    /** Rewrites a batch in one forward pass, so adding a clause does not shift the remaining rows once per row. */
    private void appendBatchClause(final String clause, final boolean usingOption) {
        final int len = _sb.length();
        final long estimatedLength = len + _propsList.size() * ((long) clause.length() + (usingOption ? SPACE_USING.length() : 0));
        final StringBuilder result = Objectory.createStringBuilder(estimatedLength <= Integer.MAX_VALUE ? (int) estimatedLength : len);

        try {
            int copiedThrough = 0;
            int usingIndex = -1;

            for (int i = "BEGIN BATCH".length(); i < len; i++) {
                final int skippedTo = skipQuotedOrComment(_sb, i, len);

                if (skippedTo >= 0) {
                    i = skippedTo;
                } else if (_sb.charAt(i) == ';') {
                    final int insertionIndex = !usingOption && usingIndex >= 0 ? usingIndex : i;
                    result.append(_sb, copiedThrough, insertionIndex);

                    if (usingOption) {
                        result.append(usingIndex >= 0 ? " AND " : SPACE_USING);
                    }

                    result.append(clause);
                    copiedThrough = insertionIndex;
                    usingIndex = -1;
                } else if (usingIndex < 0 && matchesAt(_sb, SPACE_USING, i, len)) {
                    usingIndex = i;
                }
            }

            if (copiedThrough > 0) {
                result.append(_sb, copiedThrough, len);
                // Finish the replacement before changing the live buffer.
                _sb.ensureCapacity(result.length());
                _sb.setLength(0);
                _sb.append(result);
            }
        } finally {
            Objectory.recycle(result);
        }
    }

    /**
     * Checks whether {@code cql} ends inside an unterminated CQL {@code --} or {@code //} line comment (read as CQL reads it:
     * a {@code \r} or {@code \n} ends the comment), so a line break can be written after it before anything else is.
     */
    private static boolean endsInLineComment(final CharSequence cql) {
        return endsInLineComment(cql, 0);
    }

    private static boolean endsInLineComment(final CharSequence cql, final int fromIndex) {
        final int len = cql.length();

        for (int i = fromIndex; i < len; i++) {
            final char ch = cql.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = skipQuoted(cql, i, ch);
            } else if (ch == '$' && i + 1 < len && cql.charAt(i + 1) == '$') {
                i = skipDollarQuoted(cql, i);
            } else if ((ch == '-' && i + 1 < len && cql.charAt(i + 1) == '-') || (ch == '/' && i + 1 < len && cql.charAt(i + 1) == '/')) {
                i = skipLineComment(cql, i, len);

                if (i == len - 1 && cql.charAt(i) != '\r' && cql.charAt(i) != '\n') {
                    return true;
                }
            } else if (ch == '/' && i + 1 < len && cql.charAt(i + 1) == '*') {
                i = skipBlockComment(cql, i, len);
            }
        }

        return false;
    }

    /**
     * Returns {@code true} if {@code cql[fromIndex, toIndex)} contains a CQL comment token ({@code --}, {@code //},
     * {@code /*}, or {@code *&#47;}) outside closed CQL {@code '...'}, {@code "..."}, and {@code $$...$$} literals.
     * Unlike the parent SQL check, {@code [...]} (CQL subscripts/lists) and backticks are not treated as quotes, and
     * backslashes do not escape quotes.
     */
    private static boolean containsCqlCommentToken(final CharSequence cql, final int fromIndex, final int toIndex) {
        for (int i = fromIndex; i < toIndex; i++) {
            final char ch = cql.charAt(i);

            if (ch == '\'' || ch == '"') {
                final int closedQuote = findClosingCqlQuote(cql, i, toIndex, ch);

                if (closedQuote >= 0) {
                    i = closedQuote;
                }
            } else if (ch == '$' && i + 1 < toIndex && cql.charAt(i + 1) == '$') {
                final int closingDollar = indexOf(cql, "$$", i + 2, toIndex);

                if (closingDollar >= 0) {
                    i = closingDollar + 1;
                } else {
                    i++;
                }
            } else if (i + 1 < toIndex && ((ch == '-' && cql.charAt(i + 1) == '-') || (ch == '/' && (cql.charAt(i + 1) == '/' || cql.charAt(i + 1) == '*'))
                    || (ch == '*' && cql.charAt(i + 1) == '/'))) {
                return true;
            }
        }

        return false;
    }

    /**
     * Checks the column name or expression {@code cql[fromIndex, toIndex)}: it is followed by builder output (the rest of the
     * column list, VALUES, WHERE, LIMIT), which a comment token or an open quote would swallow and a {@code ;} would cut off.
     *
     * @return the message to reject the column with, or {@code null} if it can be rendered
     */
    private static String columnTextRejection(final CharSequence cql, final int fromIndex, final int toIndex) {
        if (isPlainColumnText(cql, fromIndex, toIndex)) {
            return null;
        }

        final String problem;

        if (containsCqlCommentToken(cql, fromIndex, toIndex)) {
            problem = "contain CQL comment tokens: ";
        } else {
            final String unclosed = unclosedConstructAtEnd(cql, fromIndex, toIndex);

            if (unclosed != null) {
                problem = "end inside an unclosed CQL " + unclosed + ": ";
            } else if (containsTopLevelSemicolon(cql, fromIndex, toIndex)) {
                problem = "contain a ';' statement separator: ";
            } else {
                return null;
            }
        }

        return "Column expression must not " + problem + cql.subSequence(fromIndex, toIndex);
    }

    /** Every rendered column is checked, and nearly all of them hold no character that could be rejected. */
    private static boolean isPlainColumnText(final CharSequence cql, final int fromIndex, final int toIndex) {
        for (int i = fromIndex; i < toIndex; i++) {
            final char ch = cql.charAt(i);

            if (ch == '"') {
                // The alias of a selected property: AS "firstName".
                i = findClosingCqlQuote(cql, i, toIndex, ch);

                if (i < 0) {
                    return false;
                }
            } else if (ch == '\'' || ch == '$' || ch == '-' || ch == '/' || ch == '*' || ch == ';') {
                return false;
            }
        }

        return true;
    }

    /**
     * Removes CQL {@code //} line comments outside quoted literals/identifiers, {@code $$...$$} constants, {@code --}
     * line comments, and block comments, replacing each {@code //} comment body with a space while preserving its line
     * terminator so the parent SQL tokenizer handles CQL {@code //} comments identically to {@code --}.
     */
    private static String stripCqlDoubleSlashComments(final String expr) {
        if (!expr.contains("//")) {
            return expr;
        }

        final int len = expr.length();
        StringBuilder sb = null;
        int copiedThrough = 0;

        for (int i = 0; i < len; i++) {
            final char ch = expr.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = skipQuoted(expr, i, ch);
            } else if (expr.startsWith("$$", i)) {
                i = skipDollarQuoted(expr, i);
            } else if (expr.startsWith("--", i)) {
                i = skipLineComment(expr, i, len);
            } else if (expr.startsWith("/*", i)) {
                i = skipBlockComment(expr, i, len);
            } else if (expr.startsWith("//", i)) {
                // Quoted URLs are common. Allocate only once a real comment is found.
                if (sb == null) {
                    sb = new StringBuilder(len);
                }

                sb.append(expr, copiedThrough, i).append(' ');
                i = skipLineComment(expr, i, len);
                copiedThrough = expr.charAt(i) == '\r' || expr.charAt(i) == '\n' ? i : i + 1;
            }
        }

        return sb == null ? expr : sb.append(expr, copiedThrough, len).toString();
    }

    /**
     * Renders a raw expression ({@code where(String)}, {@code onlyIf(String)}, {@code Filters.expr(...)}, a
     * {@code SqlExpression} condition or value, an appended sort list, a select modifier set before {@code from(...)}) or,
     * when {@code isColumn} is {@code true}, a column name or expression ({@code orderBy(...)}, {@code groupBy(...)}), after
     * checking it as CQL (see the class documentation). A blank {@code expr} is left to the parent builder. A raw
     * expression whose rendered text ends inside a line comment is followed by a line break, so the comment cannot swallow
     * what is written after it.
     *
     * @param expr the expression or column text
     * @param isColumn {@code true} for a column name or expression, {@code false} for a raw expression
     * @throws IllegalStateException if this builder is closed
     * @throws IllegalArgumentException if {@code expr} contains a {@code ;} statement separator outside quotes and comments (a
     *         trailing one included), ends inside an unclosed CQL string literal, quoted identifier, {@code $$} string or
     *         block comment, or, for a raw expression, contains nothing but comments, or, for a column, contains a comment
     *         token or is a SELECT item that ends with {@code AS}; nothing is written then
     */
    @Override
    protected void appendStringExpr(final String expr, final boolean isColumn) {
        assertNotClosed();

        if (Strings.isBlank(expr)) {
            super.appendStringExpr(expr, isColumn);
            return;
        }

        if (isColumn) {
            final String rejection = columnTextRejection(expr, 0, expr.length());

            if (rejection != null) {
                throw new IllegalArgumentException(rejection);
            }

            // The parent renders an item's inline alias itself, unless it lost the alias behind a ']' in a literal, as in
            // "['a]', firstName] AS fooBar". The alias must not be converted, nor get the parent's own label after it.
            final int asIndex = _renderingSelectItem ? indexOfInlineAs(expr) : -1;

            if (asIndex < 0) {
                appendRawExpressionProtectingLiterals(expr, true);
            } else {
                final String alias = expr.substring(asIndex + 2).strip();

                if (alias.isEmpty()) {
                    throw new IllegalArgumentException("Column alias must not be blank: " + expr);
                }

                appendRawExpressionProtectingLiterals(expr.substring(0, asIndex).stripTrailing(), true);
                _sb.append(_SPACE_AS_SPACE).append(alias);
                _inlineAliasEnd = _sb.length();
            }
        } else {
            // Checked here, against the caller's text: the parent's own comment-only check only sees the '//'-stripped
            // string, so its message would quote a blank (or, before this check, a "--" stand-in) instead of what
            // where(...)/onlyIf(...)/Filters.expr(...) was given.
            if (isBlankOutsideComments(expr)) {
                throw new IllegalArgumentException("CQL expression must contain more than comments: " + expr);
            }

            final String stripped = stripCqlDoubleSlashComments(expr);

            // A raw expression (where(String), onlyIf(String), Filters.expr(...), an SqlExpression condition or value) is
            // followed by builder output: the next AND operand, an IF/IF EXISTS clause, LIMIT, ALLOW FILTERING. A quote or
            // block comment it leaves open would swallow all of that on the server. That cannot be repaired, so reject it
            // before anything is written. The scan reads the text as CQL does (quotes escaped only by doubling, so 'C:\'
            // is a complete literal).
            final String unclosed = unclosedConstructAtEnd(stripped);

            if (unclosed != null) {
                throw new IllegalArgumentException("Expression must not end inside an unclosed CQL " + unclosed + ": " + expr);
            }

            if (containsTopLevelSemicolon(stripped, 0, stripped.length())) {
                throw new IllegalArgumentException("Expression must not contain a ';' statement separator: " + expr);
            }

            final int renderStart = _sb.length();

            appendRawExpressionProtectingLiterals(stripped, false);

            // If any line comment survives rendering, keep the following LIMIT, IF or AND outside it.
            if (_sb.length() > renderStart && _sb.charAt(_sb.length() - 1) != '\n' && endsInLineComment(_sb, renderStart)) {
                _sb.append('\n');
            }
        }
    }

    /**
     * Renders the checked expression with the parent's naming policy and CQL's quoting rules.
     * The SQL tokenizer reads a backslash before a quote as an escape and a {@code ]} inside a list
     * literal as the end of a bracketed identifier. It can also rewrite the contents of a {@code $$...$$}
     * string and stop recognizing later identifiers. For example, the {@code lastName} after
     * {@code firstName = 'C:\' AND} must still become {@code last_name} under {@code PSC}.
     * Column text needs this as well: in {@code set("tags = ['a]'], root = 'C:\'")} the scanner ends the list at the
     * {@code ]} inside {@code 'a]'}, then reads {@code C} as a name, so {@code 'c:\'} would be stored without any error.
     * Replace only the ambiguous tokens with ordinary strings, then restore the original text. Each token is replaced on its
     * own, not the list around it, so that {@code firstName} in {@code [m['a]'], firstName]} is still converted.
     * A MyBatis marker with a quote or bracket in it, such as <code>#{p[q[0]]}</code>, is replaced as a whole: the parent would take
     * a stand-in inside the marker for a quote in its body and reject the expression.
     *
     * @param expr the checked expression or column text
     * @param isColumn {@code true} for column text, in which a bare {@code #} is not kept but rejected
     * @throws IllegalArgumentException if the parent rejects {@code expr}, or {@code isColumn} is {@code true} and a list with
     *         a replaced token contains a bare {@code #}
     */
    private void appendRawExpressionProtectingLiterals(final String expr, final boolean isColumn) {
        final boolean hasBracedValues = expr.indexOf('{') >= 0 && expr.indexOf(':') >= 0;
        if (!hasBracedValues && expr.indexOf("$$") < 0 && expr.indexOf('\\') < 0 && expr.indexOf(']') < 0 && expr.indexOf('#') < 0) {
            appendExpressionMappingArrayElement(expr, isColumn);
            return;
        }

        final int len = expr.length();
        final CqlText.BraceContext braces = hasBracedValues ? new CqlText.BraceContext() : null;
        char previous = 0;
        StringBuilder masked = null;
        String standIn = null;
        IntList ranges = null;
        int copiedThrough = 0;
        int listDepth = 0;
        boolean maskedInList = false;
        boolean hashInList = false;
        // No later marker can be closed either, so do not scan to the end again.
        boolean markerLeftOpen = false;

        for (int i = 0; i < len; i++) {
            final char ch = expr.charAt(i);
            int start = i;
            final int markerEnd = !markerLeftOpen && expr.startsWith("#{", i) ? myBatisMarkerEnd(expr, i) : -1;
            final boolean comment = expr.startsWith("--", i) || expr.startsWith("//", i) || expr.startsWith("/*", i);
            final boolean separator = ch == ':' && braces != null && braces.consumeSeparator(previous);
            if (braces != null && !comment && !Character.isWhitespace(ch)) {
                braces.update(ch);
                previous = ch;
            }

            if (separator && i + 1 < len && isCqlUnquotedNameStart(expr.charAt(i + 1))) {
                // Separate the colon and the name for the SQL tokenizer, which otherwise treats :array
                // as a marker even in {'k':array[0]}. Restore this zero-width span after rendering.
                start = i + 1;
            } else if (markerEnd > 0) {
                i = markerEnd;

                if (!isAmbiguousMarkerBody(expr, start + 2, markerEnd)) {
                    continue;
                }
            } else if (ch == '\'' || ch == '"') {
                i = skipQuoted(expr, i, ch);

                if (expr.indexOf('\\', start + 1, i) < 0 && (listDepth == 0 || !containsBracket(expr, start + 1, i))) {
                    continue;
                }
            } else if (expr.startsWith("$$", i)) {
                i = skipDollarQuoted(expr, i);
            } else if (comment) {
                i = expr.charAt(i + 1) == '*' ? skipBlockComment(expr, i, len) : skipLineComment(expr, i, len);

                if (listDepth == 0 || !containsBracket(expr, start, i)) {
                    continue;
                }
            } else if (ch == '#' && !expr.startsWith("#{", i)) {
                // A SQL-only # comment would silently discard later CQL predicates. Shield just the #.
                // In column text it stays visible, so that the parent rejects it.
                if (isColumn) {
                    hashInList |= listDepth > 0;
                    continue;
                }
            } else {
                markerLeftOpen |= ch == '#';

                if (ch == '[' && listDepth++ == 0) {
                    maskedInList = false;
                    hashInList = false;
                } else if (ch == ']' && listDepth > 0 && --listDepth == 0 && maskedInList && hashInList) {
                    // With its literals replaced the parent takes this list for one quoted name and accepts the '#' in it.
                    throw new IllegalArgumentException("Column expression must not contain a bare '#': " + expr);
                }

                if (listDepth == 0 || !expr.startsWith("]]", i)) {
                    continue;
                }

                // SQL reads "]]" as an escaped ']' in a quoted name: "[[1, 2]], lastName" would be one name up to its end.
                // Put a stand-in for no text between the brackets.
                start = i + 1;
            }

            if (masked == null) {
                masked = new StringBuilder(Math.min(len, 4096));
                standIn = literalStandIn(expr);
                ranges = new IntList(4);
            }

            maskedInList |= listDepth > 0;
            masked.append(expr, copiedThrough, start).append(standIn);
            copiedThrough = i + 1;
            ranges.add(start);
            ranges.add(copiedThrough);
        }

        if (masked == null) {
            appendExpressionMappingArrayElement(expr, isColumn);
            return;
        }

        final int renderStart = _sb.length();
        appendExpressionMappingArrayElement(masked.append(expr, copiedThrough, len).toString(), isColumn);

        // A single pass over the rendered text avoids shifting the tail of the live buffer once per replacement.
        // Store offsets into the original expression so that even a large literal is never copied into a substring.
        final String rendered = _sb.substring(renderStart);
        _sb.setLength(renderStart);
        copiedThrough = 0;

        for (int i = 0; i < ranges.size(); i += 2) {
            final int index = rendered.indexOf(standIn, copiedThrough);

            if (index < 0) {
                // If the parent tokenizer loses a literal, preserve the already-validated expression verbatim.
                _sb.setLength(renderStart);
                _sb.append(expr);
                return;
            }

            _sb.append(rendered, copiedThrough, index).append(expr, ranges.get(i), ranges.get(i + 1));
            copiedThrough = index + standIn.length();
        }

        _sb.append(rendered, copiedThrough, rendered.length());
    }

    /** The index of the <code>}</code> that closes the MyBatis marker at {@code start}, outside quoted text, or {@code -1}. */
    private static int myBatisMarkerEnd(final String expr, final int start) {
        for (int i = start + 2, len = expr.length(); i < len; i++) {
            final char ch = expr.charAt(i);

            if (ch == '}') {
                return i;
            } else if (ch == '\'' || ch == '"') {
                i = skipQuoted(expr, i, ch);
            } else if (expr.startsWith("$$", i)) {
                i = skipDollarQuoted(expr, i);
            }
        }

        return -1;
    }

    private static boolean isAmbiguousMarkerBody(final String expr, final int start, final int end) {
        for (int i = start; i < end; i++) {
            if ("'\"\\[]$".indexOf(expr.charAt(i)) >= 0) {
                return true;
            }
        }

        return false;
    }

    /**
     * Passes {@code expr} to the parent builder, which takes the word in {@code array[0]} or {@code array [0]} for SQL's
     * {@code ARRAY} constructor and leaves it unmapped. CQL has no such constructor: with a property {@code array} mapped by
     * {@code @Column("arr")} the statement would name a column that does not exist, while {@code tags[0]} is mapped. The parent
     * therefore sees another name with the same mapping. Where the parent maps no name at all, such as in backquotes,
     * {@code array} is put back.
     */
    private void appendExpressionMappingArrayElement(final String expr, final boolean isColumn) {
        final ImmutableMap<String, ColumnInfo> mapping = _propColumnNameMap;
        final ColumnInfo arrayColumn = mapping == null || expr.indexOf('[') < 0 ? null : mapping.get(ARRAY);

        if (arrayColumn != null && !ARRAY.equalsIgnoreCase(arrayColumn.columnName())) {
            // All lower case: every naming policy changes such a word at most in its letter case, also where the parent
            // applies the policy without the mapping. The names it must differ from are compared without case and '_',
            // because CAMEL_CASE turns array_property into arrayProperty.
            String standIn = "arrayproperty";

            while (containsIgnoringCaseAndUnderscores(expr, standIn) || containsColumnNameWith(mapping, standIn)) {
                standIn += standIn;
            }

            final String renamed = renameArrayElements(expr, standIn);

            if (renamed != null) {
                final Map<String, ColumnInfo> extended = new HashMap<>(mapping);
                extended.put(standIn, arrayColumn);
                final int renderStart = _sb.length();
                _propColumnNameMap = ImmutableMap.wrap(extended);

                try {
                    appendExpressionByParent(renamed, isColumn);
                } finally {
                    _propColumnNameMap = mapping;
                }

                final String rendered = _sb.substring(renderStart);
                _sb.setLength(renderStart);
                _sb.append(Pattern.compile(standIn, Pattern.CASE_INSENSITIVE).matcher(rendered).replaceAll(ARRAY));

                return;
            }
        }

        appendExpressionByParent(expr, isColumn);
    }

    private void appendExpressionByParent(final String expr, final boolean isColumn) {
        _renderingExpression = true;

        try {
            super.appendStringExpr(expr, isColumn);
        } finally {
            _renderingExpression = false;
        }
    }

    private static boolean containsColumnNameWith(final Map<String, ColumnInfo> mapping, final String name) {
        for (final ColumnInfo column : mapping.values()) {
            if (containsIgnoringCaseAndUnderscores(column.columnName(), name)) {
                return true;
            }
        }

        return false;
    }

    private static boolean containsIgnoringCaseAndUnderscores(final String text, final String lowerCaseName) {
        return text.replace("_", "").toLowerCase(Locale.ROOT).contains(lowerCaseName);
    }

    private static boolean containsBracket(final String text, final int fromIndex, final int toIndex) {
        return text.indexOf('[', fromIndex, toIndex) >= 0 || text.indexOf(']', fromIndex, toIndex) >= 0;
    }

    /**
     * Returns the index of the first {@code AS} outside quotes and brackets that follows an expression, or {@code -1}.
     * Without a list or a backslash there is nothing to look for: the parent finds every other inline alias.
     */
    private static int indexOfInlineAs(final String expr) {
        if (expr.indexOf('[') < 0 && expr.indexOf('\\') < 0) {
            return -1;
        }

        final int len = expr.length();
        int depth = 0;
        char previous = ','; // the last character that is not whitespace

        for (int i = 0; i < len; i++) {
            final char ch = expr.charAt(i);
            final int skippedTo = skipQuotedOrComment(expr, i, len);

            if (skippedTo >= 0) {
                i = skippedTo;
            } else if (isCqlUnquotedNameChar(ch)) {
                // After an operator, a '.' or a ':' the word is a column or bind marker named "as".
                if (depth == 0 && (isCqlUnquotedNameChar(previous) || "'\"$)]}?".indexOf(previous) >= 0) && isKeywordAt(expr, "AS", i, len)) {
                    return i;
                }

                while (i + 1 < len && isCqlUnquotedNameChar(expr.charAt(i + 1))) {
                    i++;
                }
            } else if (ch == '(' || ch == '[' || ch == '{') {
                depth++;
            } else if (ch == ')' || ch == ']' || ch == '}') {
                depth--;
            }

            if (!Character.isWhitespace(ch)) {
                previous = ch;
            }
        }

        return -1;
    }

    /**
     * Replaces each unqualified word {@code array} before a {@code [} with {@code name}, outside quotes, comments and
     * <code>#{...}</code> markers.
     *
     * @return the changed expression, or {@code null} if it has no such word
     */
    private static String renameArrayElements(final String expr, final String name) {
        final int len = expr.length();
        StringBuilder renamed = null;
        int copiedThrough = 0;
        char previous = ' '; // the last character that is not whitespace

        for (int i = 0; i < len; i++) {
            final char ch = expr.charAt(i);
            final int skippedTo = expr.startsWith("#{", i) ? expr.indexOf('}', i) : skipQuotedOrComment(expr, i, len);

            if (skippedTo >= 0) {
                i = skippedTo;
            } else if (isCqlUnquotedNameChar(ch)) {
                final int start = i;

                while (i + 1 < len && isCqlUnquotedNameChar(expr.charAt(i + 1))) {
                    i++;
                }

                final int next = skipWhitespace(expr, i + 1);
                final boolean bindMarker = start > 0 && expr.charAt(start - 1) == ':'; // Compact map separators have already been protected.

                if (i + 1 - start == ARRAY.length() && expr.startsWith(ARRAY, start) && previous != '.' && !bindMarker && next < len
                        && expr.charAt(next) == '[') {
                    if (renamed == null) {
                        renamed = new StringBuilder(len + name.length());
                    }

                    renamed.append(expr, copiedThrough, start).append(name);
                    copiedThrough = i + 1;
                }
            }

            if (!Character.isWhitespace(ch)) {
                previous = ch;
            }
        }

        return renamed == null ? null : renamed.append(expr, copiedThrough, len).toString();
    }

    private static String literalStandIn(final String expr) {
        // Look for an absent prefix, even if all private-use characters appear in the input. Extend with the
        // less frequent next character so the number of candidate positions at least halves at every step.
        String prefix = "'\uE000";

        while (expr.contains(prefix)) {
            int balance = 0;

            for (int i = expr.indexOf(prefix); i >= 0; i = expr.indexOf(prefix, i + prefix.length())) {
                final int next = i + prefix.length();

                if (next < expr.length()) {
                    balance += expr.charAt(next) == '\uE000' ? 1 : -1;
                }
            }

            prefix += balance > 0 ? '\uE001' : '\uE000';
        }

        return prefix + '\'';
    }

    /**
     * Finds the reserved word {@code keyword} (given in upper case) outside quotes and comments in {@code cql[0, toIndex)}.
     * It is matched in any letter case and between any whitespace, because a clause may come from {@code append(String)},
     * which keeps the caller's text ({@code append("where id = 1")}).
     *
     * @return the index at which a clause can be inserted before the keyword (the whitespace before it, or the keyword itself
     *         if it directly follows a quoted name or a comment: a line comment's line break must stay before the new clause),
     *         or {@code -1} if there is no such keyword
     */
    private static int indexOfKeyword(final CharSequence cql, final String keyword, final int toIndex) {
        int insertionIndex = -1; // -1 while no keyword can start at i

        for (int i = 0; i < toIndex; i++) {
            final int skippedTo = skipQuotedOrComment(cql, i, toIndex);

            if (skippedTo >= 0) {
                i = skippedTo;
                insertionIndex = i + 1;
            } else if (Character.isWhitespace(cql.charAt(i))) {
                insertionIndex = i;
            } else if (insertionIndex >= 0 && isKeywordAt(cql, keyword, i, toIndex)) {
                return insertionIndex;
            } else {
                insertionIndex = -1;
            }
        }

        return -1;
    }

    private static boolean isKeywordAt(final CharSequence cql, final String keyword, final int index, final int toIndex) {
        final int end = index + keyword.length();

        if (end > toIndex || (end < toIndex && isCqlUnquotedNameChar(cql.charAt(end)))) {
            return false;
        }

        for (int i = 0; i < keyword.length(); i++) {
            final char expected = keyword.charAt(i);
            final char actual = cql.charAt(index + i);

            if (actual != expected && actual != Character.toLowerCase(expected)) {
                return false;
            }
        }

        return true;
    }

    /**
     * Returns whether this builder is a {@code batchInsert(...)} builder whose {@code BEGIN BATCH} header has already
     * been rendered. The header check selects how a TTL, TIMESTAMP, or IF clause is applied: once per row for a batch,
     * but once at the end (before any trailing clause) for a single statement.
     */
    private boolean isBatchInsert() {
        return N.notEmpty(_propsList) && matchesAt(_sb, "BEGIN BATCH", 0, _sb.length());
    }

    /**
     * Adds a conditional IF clause to the CQL statement with the specified expression.
     *
     * <p>The IF clause enables lightweight transactions (LWT) in Cassandra by adding conditions
     * that must be met for the operation to succeed. This is particularly useful for ensuring
     * data consistency in concurrent environments. Note that Cassandra accepts arbitrary IF
     * conditions on UPDATE and DELETE only; INSERT supports only {@link #ifNotExists()}.</p>
     *
     * <p>The method is named {@code onlyIf} because {@code if} is a Java keyword.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // UPDATE with a raw expression (its identifiers converted by the naming policy, its literals kept as written)
     * String cql = PSC.update("users")
     *                 .set("status")
     *                 .where(Filters.eq("id", 123))
     *                 .onlyIf("status = 'inactive'")
     *                 .build().query();
     * // Output: UPDATE users SET status = ? WHERE id = ? IF status = 'inactive'
     *
     * // DELETE with a raw expression
     * String deleteCql = PSC.deleteFrom("users")
     *                 .where(Filters.eq("id", 123))
     *                 .onlyIf("version = 1")
     *                 .build().query();
     * // Output: DELETE FROM users WHERE id = ? IF version = 1
     * }</pre>
     *
     * @param expr the conditional expression as a string
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, this builder is not an UPDATE or DELETE statement, or if
     *         the table or required {@code where(...)} clause has not yet been supplied, an IF clause already exists,
     *         or USING TIMESTAMP was specified
     * @throws IllegalArgumentException if {@code expr} is {@code null}, empty, or blank, contains nothing but comments,
     *         or ends inside an unclosed CQL block comment, string literal, quoted identifier or {@code $$} string (read as
     *         CQL reads it: a quote is escaped only by doubling, so {@code 'C:\'} is a complete literal), which would
     *         swallow the rest of the statement, or contains a {@code ;} statement separator outside quotes and comments;
     *         the builder is then left unchanged. The builder replaces each {@code //} comment with a space.
     *         The parent tokenizer normally removes {@code --} and closed block comments. If a trailing line
     *         comment remains, this builder terminates it with a line break. A quoted literal or identifier,
     *         including a {@code $$...$$} string, keeps its contents and does not interfere with the naming
     *         policy applied to subsequent identifiers
     * @see #onlyIf(Condition)
     */
    public CqlBuilder onlyIf(final String expr) throws IllegalStateException, IllegalArgumentException {
        assertNotClosed();
        if (_op != OperationType.UPDATE && _op != OperationType.DELETE) {
            throw new IllegalStateException("IF conditions are valid only for UPDATE and DELETE statements");
        }

        checkTableSpecified();
        checkTimestampNotSpecifiedForIfClause();
        checkWhereSpecifiedForIfClause();
        checkIfClauseNotSpecified();
        N.checkArgument(Strings.isNotBlank(expr), "'expr' can't be null or blank");

        // Atomic like onlyIf(Condition): appendStringExpr can still reject the expression (e.g. a comment-only one,
        // since abacus-query 4.9.4) after " IF " was emitted, which left a dangling "... IF " behind.
        return mutateAtomically(() -> {
            init(true);
            _sb.append(_SPACE_IF_SPACE);
            appendStringExpr(expr, false);
            _ifClauseSpecified = true;
        });
    }

    /**
     * Adds a conditional IF clause to the CQL statement with the specified condition.
     *
     * <p>The method is named {@code onlyIf} because {@code if} is a Java keyword. Note that
     * Cassandra accepts arbitrary IF conditions on UPDATE and DELETE only; INSERT supports only
     * {@link #ifNotExists()}.</p>
     *
     * <p>If rendering rejects the condition, the builder retains its previous CQL, values, and parameter
     * names so the caller can retry with a valid condition.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // DELETE with a single condition
     * String deleteCql = PSC.deleteFrom("users")
     *                 .where(Filters.eq("id", 123))
     *                 .onlyIf(Filters.eq("version", 1))
     *                 .build().query();
     * // Output: DELETE FROM users WHERE id = ? IF version = ?
     *
     * // UPDATE with a compound condition (operands are NOT parenthesized, per Cassandra's LWT grammar)
     * String updateCql = PSC.update("users")
     *                 .set("status")
     *                 .where(Filters.eq("id", 123))
     *                 .onlyIf(Filters.and(Filters.eq("status", "inactive"), Filters.lt("retryCount", 3)))
     *                 .build().query();
     * // Output: UPDATE users SET status = ? WHERE id = ? IF status = ? AND retry_count < ?
     * }</pre>
     *
     * @param cond the condition object for the IF clause
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, this builder is not an UPDATE or DELETE statement, or if
     *         the table or required {@code where(...)} clause has not yet been supplied, an IF clause already exists,
     *         or USING TIMESTAMP was specified
     * @throws IllegalArgumentException if {@code cond} is {@code null}, uses an unsupported CQL condition (including LIKE, OR,
     *         BETWEEN, NOT IN, a multi-column IN, or a subquery), is a clause such as a WHERE clause ({@code Filters.where(...)}) rather than a
     *         relation, has an empty junction/IN list or a null IN value,
     *         or compares null with an operator other than {@code =} or {@code !=}
     * @see #onlyIf(String)
     * @see com.landawn.abacus.query.Filters
     */
    public CqlBuilder onlyIf(final Condition cond) throws IllegalStateException, IllegalArgumentException {
        assertNotClosed();
        if (_op != OperationType.UPDATE && _op != OperationType.DELETE) {
            throw new IllegalStateException("IF conditions are valid only for UPDATE and DELETE statements");
        }

        checkTableSpecified();
        checkTimestampNotSpecifiedForIfClause();
        checkWhereSpecifiedForIfClause();
        checkIfClauseNotSpecified();
        N.checkArgNotNull(cond, cs.cond);

        return mutateAtomically(() -> {
            init(true);
            _sb.append(_SPACE_IF_SPACE);

            // The parent checkpoint restores both rendered text/values and named-parameter bookkeeping
            // when a later condition fails, so a retry uses the same parameter names as a fresh builder.
            _renderingIfCondition = true;

            try {
                appendCondition(cond);
            } finally {
                _renderingIfCondition = false;
            }

            _ifClauseSpecified = true;
        });
    }

    /**
     * Adds an IF EXISTS clause to the CQL statement.
     *
     * <p>The IF EXISTS clause is used with UPDATE and DELETE operations to ensure the operation
     * only executes if the target row exists. This provides a lightweight transaction that
     * prevents unnecessary operations and can help with error handling.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // UPDATE only if row exists
     * String updateCql = PSC.update("users")
     *                 .set("lastLogin")
     *                 .where(Filters.eq("id", 123))
     *                 .ifExists()
     *                 .build().query();
     * // Output: UPDATE users SET last_login = ? WHERE id = ? IF EXISTS
     *
     * // DELETE only if row exists
     * String deleteCql = PSC.deleteFrom("users")
     *                 .where(Filters.eq("id", 123))
     *                 .ifExists()
     *                 .build().query();
     * // Output: DELETE FROM users WHERE id = ? IF EXISTS
     * }</pre>
     *
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, this builder is not an UPDATE or DELETE statement, or if
     *         the table or required {@code where(...)} clause has not yet been supplied, an IF clause already exists,
     *         or USING TIMESTAMP was specified
     * @see #ifNotExists()
     * @see #onlyIf(String)
     * @see #onlyIf(Condition)
     */
    public CqlBuilder ifExists() throws IllegalStateException {
        assertNotClosed();

        if (_op != OperationType.UPDATE && _op != OperationType.DELETE) {
            throw new IllegalStateException("IF EXISTS is valid only for UPDATE and DELETE statements");
        }

        checkTableSpecified();
        checkTimestampNotSpecifiedForIfClause();
        checkWhereSpecifiedForIfClause();
        checkIfClauseNotSpecified();
        init(true);

        appendIfClause(SPACE_IF_EXISTS);
        _ifClauseSpecified = true;

        return this;
    }

    /**
     * Adds an IF NOT EXISTS clause to the CQL statement.
     *
     * <p>The IF NOT EXISTS clause is used with INSERT operations to ensure the operation only
     * executes if the target row does not already exist. This provides a lightweight transaction
     * that prevents duplicate insertions and can be useful for ensuring data uniqueness. Note that
     * {@code IF NOT EXISTS} is valid only on INSERT statements; for conditional UPDATE/DELETE use
     * {@link #ifExists()} or {@link #onlyIf(Condition)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // INSERT only if row doesn't exist
     * String cql = PSC.insert("id", "name", "email")
     *                 .into("users")
     *                 .ifNotExists()
     *                 .build().query();
     * // Output: INSERT INTO users (id, name, email) VALUES (?, ?, ?) IF NOT EXISTS
     * }</pre>
     *
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, this builder is not an INSERT statement, or if
     *         {@code into(...)} has not yet supplied the table, an IF clause already exists,
     *         or USING TIMESTAMP was specified
     * @see #ifExists()
     * @see #onlyIf(String)
     * @see #onlyIf(Condition)
     */
    public CqlBuilder ifNotExists() throws IllegalStateException {
        assertNotClosed();

        if (_op != OperationType.ADD) {
            throw new IllegalStateException("IF NOT EXISTS is valid only for INSERT statements");
        }

        checkTableSpecified();
        checkTimestampNotSpecifiedForIfClause();
        checkIfClauseNotSpecified();
        init(true);

        appendIfClause(SPACE_IF_NOT_EXISTS);
        _ifClauseSpecified = true;

        return this;
    }

    /**
     * Adds an ALLOW FILTERING clause to the CQL statement.
     *
     * <p>The ALLOW FILTERING clause permits queries that require server-side filtering,
     * which can be expensive and slow. This should be used with caution and only when
     * necessary, as it can significantly impact performance on large datasets.</p>
     *
     * <p>Typical use cases include:</p>
     * <ul>
     *   <li>Filtering on non-indexed columns</li>
     *   <li>Range queries on clustering columns without all preceding columns</li>
     *   <li>Secondary index queries with additional filtering</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Query with filtering on non-indexed column
     * String ageQuery = PSC.select("id", "name", "age")
     *                 .from("users")
     *                 .where(Filters.gt("age", 18))
     *                 .allowFiltering()
     *                 .build().query();
     * // Output: SELECT id, name, age FROM users WHERE age > ? ALLOW FILTERING
     *
     * // Complex query requiring filtering
     * String eventQuery = PSC.select("*")
     *                 .from("events")
     *                 .where(Filters.and(Filters.eq("type", "login"), Filters.ge("timestamp", yesterday)))
     *                 .allowFiltering()
     *                 .build().query();
     * // Output: SELECT * FROM events WHERE type = ? AND timestamp >= ? ALLOW FILTERING
     * }</pre>
     *
     * <p><b>Performance Warning:</b> Use this clause sparingly as it can cause full table scans
     * and significantly impact query performance.</p>
     *
     * <p>CQL requires {@code ALLOW FILTERING} to be the final clause of a SELECT statement, so it is rendered by
     * {@link #build()} after every other clause, regardless of whether {@code where(...)}, {@code orderBy(...)} or
     * {@code limit(...)} is called before or after this method.</p>
     *
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, this builder is not a SELECT statement, or if
     *         {@code from(...)} has not yet supplied the table, or ALLOW FILTERING was already specified
     */
    public CqlBuilder allowFiltering() throws IllegalStateException {
        assertNotClosed();

        if (_op != OperationType.QUERY) {
            throw new IllegalStateException("ALLOW FILTERING is valid only for SELECT statements");
        }

        checkTableSpecified();

        if (_allowFilteringSpecified) {
            throw new IllegalStateException("ALLOW FILTERING has already been specified");
        }

        init(true);
        // Not appended here: a later where()/orderBy()/limit() would land after it and produce CQL that
        // Cassandra rejects. build() emits the clause once every other clause has been rendered.
        _allowFilteringSpecified = true;

        return this;
    }

    /**
     * Finalizes the CQL statement, releases the builder's internal resources and returns the CQL text together with
     * its parameters. A requested {@link #allowFiltering() ALLOW FILTERING} clause is appended here, after every
     * other clause, because CQL requires it to be the last clause of a SELECT statement. If the statement ends with a
     * qualified JOIN that still lacks its {@code on(...)}/{@code using(...)} condition, the parent builder rejects it
     * without closing this builder, which is then left unchanged.
     *
     * @return the built CQL and its parameters
     * @throws IllegalStateException if this builder is closed, or the statement is incomplete (for example an UPDATE
     *         without {@code set(...)} columns)
     */
    @Override
    public SP build() throws IllegalStateException {
        assertNotClosed();
        checkNotRenderingSet();

        if (!_allowFilteringSpecified) {
            try {
                return super.build();
            } finally {
                if (_sb == null) {
                    _assignedColumns = Set.of();
                    _additionalKeyColumns = Set.of();
                }
            }
        }

        final int lengthBeforeAllowFiltering = _sb.length();

        _sb.append(_SPACE_ALLOW_FILTERING);

        try {
            return super.build();
        } catch (final RuntimeException | Error e) {
            // WHY: the parent rejects an incomplete qualified JOIN before it releases the builder, leaving it open for a retry
            // (on(...) then build()); the clause appended above stayed mid-statement and was appended once more by that retry:
            // "SELECT a FROM t JOIN u ALLOW FILTERING ON t.id = u.id ALLOW FILTERING". A released builder has no buffer left.
            if (_sb != null) {
                _sb.setLength(lengthBeforeAllowFiltering);
            }

            throw e;
        }
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException if a generated target is a primary-key column or repeats an earlier SET column
     */
    @Override
    public CqlBuilder set(final String expr) {
        // The parent routes a single name through the overridable set(Collection) for subclasses. Our String
        // path handles an immutable name without a snapshot of a caller's collection.
        // Check builder state before argument blankness so IllegalStateException precedes IllegalArgumentException,
        // matching every sibling set(...) overload.
        if (getClass() != CqlBuilder.class || expr == null || !canAppendSet()) {
            return super.set(expr);
        }
        if (expr.isBlank()) {
            throw new IllegalArgumentException("SET expression must not be blank");
        }
        return set((Object) expr, null);
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException if the name targets a primary-key column or repeats an earlier SET column
     */
    @Override
    public CqlBuilder set(final String propOrColumnName, final Object value) {
        if (getClass() != CqlBuilder.class || propOrColumnName == null || !canAppendSet()) {
            // Preserve the parent's call through an overridden set(Map) for a custom builder.
            return super.set(propOrColumnName, value);
        }

        // The name and value are already stable. Let the parent do its normal SET validation.
        final Map<String, Object> assignment = Collections.singletonMap(propOrColumnName, value);
        return renderSet(() -> appendSet(_entityClass, List.of(propOrColumnName), () -> super.set(assignment)));
    }

    /**
     * Sets the columns to update from the property values of {@code entity}, excluding {@code excludedPropNames}.
     *
     * <p>Overridden so that, for an entity bean, the primary-key properties (via {@code @Id} / registered keys) are
     * excluded from the SET list as well: Cassandra rejects SET on partition/clustering key columns, which belong in
     * the WHERE clause. When this bean differs from the table bean it supplies the mapping only for these
     * assignments. A {@code String} names a column. A {@code Map} supplies property values, and a map key
     * targeting a known primary-key column is rejected. A property name or map key is excluded when
     * {@code excludedPropNames.contains(key)}, so a {@code SortedSet} such as
     * {@code new TreeSet<>(String.CASE_INSENSITIVE_ORDER)} keeps its comparator, and a set whose {@code contains} throws a
     * {@code ClassCastException} or {@code NullPointerException} for a key excludes nothing. Null, non-String
     * and duplicate map keys are rejected before exclusions. Retained keys must be non-blank.</p>
     *
     * @param entity the entity bean whose updatable properties supply the SET values, or a column name / property map
     * @param excludedPropNames properties to exclude from the update (may be {@code null})
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed or is not an UPDATE statement, or {@code where(...)} (or
     *         another clause that follows SET) has already been called
     * @throws IllegalArgumentException if {@code entity} is {@code null}, a Collection or array, a blank String, an empty
     *         Map or a Map with a null, duplicate or non-String key, a retained blank key or no entry left after
     *         exclusions, any other object that is neither a Map nor an entity bean, or a bean with no updatable (non-key)
     *         property left after the exclusions are applied, or a generated assignment repeats a column
     *         or addresses a primary-key column
     */
    @Override
    public CqlBuilder set(final Object entity, final Set<String> excludedPropNames) throws IllegalStateException, IllegalArgumentException {
        if (!canAppendSet()) {
            return super.set(entity, excludedPropNames);
        }

        if (entity instanceof final Map<?, ?> props) {
            return setProperties(props, excludedPropNames);
        }

        return renderSet(() -> {
            if (entity instanceof final String column) {
                // Not super.set(entity, ...): for a subclass the parent passes a String on to the overridable set(String),
                // which would re-enter this method while the assignment is being rendered.
                final List<String> columns = List.of(column);
                appendSet(_entityClass, columns, () -> super.set(columns));
                return;
            }

            if (entity == null || entity instanceof Collection || entity.getClass().isArray() || !Beans.isBeanClass(entity.getClass())) {
                super.set(entity, excludedPropNames);
                return;
            }

            final Class<?> entityClass = entity.getClass();
            final Set<String> excluded = withIdPropNames(entityClass, excludedPropNames);
            appendSet(entityClass, QueryUtil.updatePropNames(entityClass, excluded), () -> super.set(entity, excluded));
        });
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException if a name targets a primary-key column or repeats a CQL column in this or an earlier SET list
     */
    @Override
    public CqlBuilder set(final Map<String, Object> props) {
        return props == null || !canAppendSet() ? super.set(props) : setProperties(props, null);
    }

    private CqlBuilder setProperties(final Map<?, ?> props, final Set<String> excludedPropNames) {
        return renderSet(() -> {
            // Validation and rendering must use the same entries, even for a live view or a
            // map whose keySet() and entrySet() have different encounter orders.
            final Map<String, Object> snapshot = columnSnapshot(props);
            if (!snapshot.isEmpty() && N.notEmpty(excludedPropNames)) {
                snapshot.keySet().removeIf(name -> excludes(excludedPropNames, name));
                N.checkArgument(!snapshot.isEmpty(), "No properties remain after exclusions are applied");
            }

            appendSet(_entityClass, snapshot.keySet(), () -> super.set(snapshot));
        });
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException if a name targets a primary-key column or repeats a CQL column in this or an earlier SET list
     */
    @Override
    public CqlBuilder set(final Collection<String> propOrColumnNames) {
        if (propOrColumnNames == null || !canAppendSet()) {
            return super.set(propOrColumnNames);
        }

        return renderSet(() -> {
            // The implicit SET already uses our own column list. Snapshot a caller's live view once
            // so a second traversal cannot render a different column, even a key.
            final Collection<String> snapshot = propOrColumnNames == _propOrColumnNames ? propOrColumnNames : new ArrayList<>(propOrColumnNames);
            appendSet(_entityClass, snapshot, () -> super.set(snapshot));
        });
    }

    // Let the parent report its state error before probing exclusions or validating duplicates.
    // A legal UPDATE has no later clause before WHERE, including when SET follows USING TTL.
    private boolean canAppendSet() {
        checkNotRenderingSet();
        return _op == OperationType.UPDATE && _sb != null && !isClauseAppended(SK.WHERE);
    }

    private void checkNotRenderingSet() {
        // A getter, iterator or converter can call back into this builder. The parent's rollback
        // truncates appended text, but cannot undo a USING insertion or CQL-specific clause flags.
        if (_renderingSet) {
            throw new IllegalStateException("Cannot modify or build the same statement while rendering a SET assignment");
        }
    }

    private CqlBuilder renderSet(final Runnable action) {
        _renderingSet = true;
        try {
            action.run();
            return this;
        } finally {
            _renderingSet = false;
        }
    }

    private void appendSet(final Class<?> entityClass, final Collection<?> targets, final Runnable render) {
        final Class<?> tableClass = _entityClass;
        final boolean otherBean = entityClass != tableClass && _entityInfo != null && !isMapEntityClass(tableClass);
        final Set<String> previous = _setListStarted ? _assignedColumns : Set.of();
        final Set<String> otherKeys = _setListStarted ? _additionalKeyColumns : Set.of();
        Set<String> newKeys = Set.of();
        final Set<String> keys = mutationKeys(entityClass);
        final Set<String> pending = CqlColumns.assignmentTargets(entityClass, _namingPolicy, targets, keys, previous);
        if (!otherKeys.isEmpty()) {
            for (final String column : pending) {
                if (otherKeys.contains(column)) {
                    throw new IllegalArgumentException("Cannot assign a primary-key column: " + column);
                }
            }
        }

        if (otherBean) {
            // The parent switches to the value bean to render this list. Its keys and the
            // original table keys may have entirely different property and column names.
            CqlColumns.checkKeys(_propColumnNameMap, _namingPolicy, mutationKeys(tableClass), pending, previous);
            if (!keys.isEmpty()) {
                newKeys = CqlColumns.assignmentTargets(entityClass, _namingPolicy, keys, Set.of(), Set.of());
            }
        }
        try {
            render.run();
        } finally {
            if (otherBean && _sb != null) {
                // Subsequent SET and WHERE calls still refer to the table bean even if rendering threw.
                setEntityClass(tableClass);
            }
        }

        // The parent restores its statement on failure. Publish names only after it succeeds.
        _assignedColumns = mergeColumns(previous, pending);
        _additionalKeyColumns = mergeColumns(otherKeys, newKeys);
    }

    private static Set<String> mergeColumns(final Set<String> previous, final Set<String> pending) {
        if (previous.isEmpty()) {
            return pending;
        }
        if (pending.isEmpty()) {
            return previous;
        }

        // Keep a lone name in a singleton set until a second call actually adds a column.
        final Set<String> result = previous.size() == 1 ? N.newHashSet(previous) : previous;
        result.addAll(pending);
        return result;
    }

    // The parent's renderer preserves SQL keywords such as CURRENT_TIMESTAMP under CAMEL_CASE.
    // Use its exact spelling for duplicate detection even when QueryUtil would remove underscores.
    static String unmappedColumnName(final String name, final NamingPolicy namingPolicy) {
        return normalizeColumnName(name, namingPolicy);
    }

    private static Set<String> mutationKeys(final Class<?> entityClass) {
        // Filtering out the Java key property still leaves aliases for its physical column, e.g.
        // @Id @Column(name = "UPC") id and @Column(name = "upc") label address the same unquoted CQL identifier.
        return entityClass != null && Beans.isBeanClass(entityClass) && !isMapEntityClass(entityClass)
                ? CassandraExecutorBase.canonicalKeyPropNameSet(entityClass)
                : Set.of();
    }

    /**
     * Sets the columns to update to the updatable properties of {@code entityClass}, excluding {@code excludedPropNames}.
     *
     * <p>Overridden so that the primary-key properties (via {@code @Id} / registered keys) are excluded from the SET
     * list as well. Cassandra requires partition and clustering key columns in WHERE. When the class differs
     * from the table bean its mapping applies only to these assignments. A property is excluded when
     * {@code excludedPropNames.contains(name)}, so the set's own membership rule applies (for example the
     * comparator of {@code new TreeSet<>(String.CASE_INSENSITIVE_ORDER)}, also through an unmodifiable view of it).</p>
     *
     * @param entityClass the entity class whose updatable properties become the SET columns
     * @param excludedPropNames properties to exclude from the update (may be {@code null})
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed or is not an UPDATE statement, or {@code where(...)} (or
     *         another clause that follows SET) has already been called
     * @throws IllegalArgumentException if {@code entityClass} is {@code null} or is not an entity bean class, or no
     *         updatable (non-key) property is left after the exclusions are applied, or {@code entityClass} is a {@code Map} entity class
     *         (use {@code set(Object)} for its entries), or a generated assignment repeats a column or addresses a primary-key column
     */
    @Override
    public CqlBuilder set(final Class<?> entityClass, final Set<String> excludedPropNames) throws IllegalStateException, IllegalArgumentException {
        if (entityClass == null || !canAppendSet() || !Beans.isBeanClass(entityClass)) {
            return super.set(entityClass, excludedPropNames);
        }

        if (isMapEntityClass(entityClass)) {
            // A Map entity class has no SET columns (see isMapEntityClass); the parent would set its getters ("SET empty = ?").
            // Map.class makes the parent run its own state checks (closed / not UPDATE / after WHERE) first, as for any other
            // non-bean class, and then reject the class as a Map, which is reported here with the entity class named.
            try {
                return super.set(Map.class, excludedPropNames);
            } catch (final IllegalArgumentException e) {
                throw new IllegalArgumentException("A Map entity class has no fixed columns to set: " + entityClass.getName()
                        + "; pass the entity (its entries) or a Map to set(Object) instead", e);
            }
        }

        return renderSet(() -> {
            final Set<String> excluded = withIdPropNames(entityClass, excludedPropNames);
            appendSet(entityClass, QueryUtil.updatePropNames(entityClass, excluded), () -> super.set(entityClass, excluded));
        });
    }

    /**
     * @return {@code null} when {@code entityClass} declares no key property and {@code excludedPropNames} is null or
     *         empty; otherwise a new {@code HashSet} holding the key property names of {@code entityClass} plus every
     *         updatable property name that {@code excludedPropNames} itself reports as contained (never
     *         {@code excludedPropNames} itself)
     * @throws IllegalArgumentException if {@code entityClass} is not an entity bean class
     */
    private static Set<String> withIdPropNames(final Class<?> entityClass, final Set<String> excludedPropNames) throws IllegalArgumentException {
        final List<String> idPropNames = canonicalKeyPropNames(entityClass);

        if (N.isEmpty(idPropNames) && N.isEmpty(excludedPropNames)) {
            return null;
        }

        final Set<String> result = N.newHashSet(idPropNames);

        if (N.notEmpty(excludedPropNames)) {
            // WHY: the parent asks the exclusion set itself (QueryUtil.updatePropNames -> N.excludeAll), so a set with its own
            // membership rule, such as new TreeSet<>(String.CASE_INSENSITIVE_ORDER) holding "FIRSTNAME" or an unmodifiable or
            // synchronized view of one, excludes firstName from a class without keys. Copying it into a new set to add the key
            // names lost that rule for a class with keys; instead ask the caller's set via excludes(...) about each name the
            // parent checks, as set(Map, Set) does for map keys, and hand the parent one plain HashSet of the matched names, so
            // the class-with-keys and class-without-keys paths exclude the same updatable properties.
            for (final String propName : QueryUtil.updatePropNames(entityClass, null)) {
                if (excludes(excludedPropNames, propName)) {
                    result.add(propName);
                }
            }
        }

        return result;
    }

    private static <V> Map<String, V> columnSnapshot(final Map<?, ? extends V> source) {
        // Capture one entry view. AbstractMap.size() can request a different view, and
        // IdentityHashMap can supply equal spellings that a plain LinkedHashMap would merge.
        final Set<? extends Map.Entry<?, ? extends V>> entries = source.entrySet();
        final Map<String, V> copy = LinkedHashMap.newLinkedHashMap(Math.clamp(entries.size(), 0, 4096));

        for (final Map.Entry<?, ? extends V> entry : entries) {
            if (entry == null || !(entry.getKey() instanceof final String key)) {
                throw new IllegalArgumentException("Column names must be non-null strings");
            }

            // A null return from put() can also mean that an existing null value was replaced.
            final int size = copy.size();
            copy.put(key, entry.getValue());
            if (copy.size() == size) {
                throw new IllegalArgumentException("Duplicate column name: " + key);
            }
        }

        return copy;
    }

    /**
     * {@code excludedPropNames.contains(propName)}, except that a probe the set rejects with a {@code ClassCastException} or
     * {@code NullPointerException} is answered {@code false}.
     *
     * @param excludedPropNames the caller's excluded names
     * @param propName the property name or map key to test
     * @return whether {@code excludedPropNames} itself reports {@code propName} as contained
     */
    private static boolean excludes(final Set<String> excludedPropNames, final String propName) {
        // WHY: the parent never lets an exclusion probe fail (N.excludeAll's safeContains), and set(...)/insert(map), which now
        // ask the caller's set directly, used to copy it or remove map keys by lookup. A set that cannot even compare a String
        // (a TreeSet<Integer> passed as a raw Set, a comparator throwing NPE) must exclude nothing, not fail
        // set(...)/insert(map)/delete(Class).
        try {
            return excludedPropNames.contains(propName);
        } catch (final ClassCastException | NullPointerException e) {
            return false;
        }
    }

    /**
     * Returns {@code propNames} without the names that {@code excludedPropNames} {@link #excludes(Set, String) excludes}:
     * {@code propNames} itself if none is excluded, otherwise a new immutable list in the same order.
     *
     * @param propNames the property names of a class, as {@code QueryUtil} lists them with no exclusion
     * @param excludedPropNames the caller's excluded names (may be {@code null})
     * @return the names left
     */
    private static List<String> withoutExcluded(final List<String> propNames, final Set<String> excludedPropNames) {
        // WHY: since abacus-query 4.10.1 QueryUtil.insertPropNames/updatePropNames/selectPropNames(Class, false, ...) call the
        // set's contains(...) without catching what it throws, so a set that cannot compare a String (a TreeSet<Integer>
        // passed as a raw Set, a comparator or contains(...) throwing NullPointerException) failed insert(Class|bean),
        // update(Class) and select(Class), while every other exclusion path of this builder treats it as excluding nothing.
        // QueryUtil's list without exclusions is filtered here instead; the same list instance is kept when nothing is
        // excluded, for the builders' identity-based fast paths.
        if (N.isEmpty(excludedPropNames)) {
            return propNames;
        }

        List<String> result = null;

        for (int i = 0, size = propNames.size(); i < size; i++) {
            final String propName = propNames.get(i);

            if (excludes(excludedPropNames, propName)) {
                if (result == null) {
                    result = new ArrayList<>(propNames.subList(0, i));
                }
            } else if (result != null) {
                result.add(propName);
            }
        }

        return result == null ? propNames : Collections.unmodifiableList(result);
    }

    /**
     * Sets the FROM clause to one Cassandra table.
     *
     * <p>CQL SELECT and column-DELETE statements operate on exactly one table. The table may be
     * keyspace-qualified and may use quoted identifiers, but table aliases, joins, subqueries, and
     * comma-separated tables are not supported.</p>
     *
     * <p><b>Usage Example:</b></p>
     * <pre>{@code
     * String cql = PSC.select("id", "name").from("app.users").build().query();
     * // Output: SELECT id, name FROM app.users
     * }</pre>
     *
     * @param expr one table name, optionally keyspace-qualified
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the current operation is not SELECT or DELETE, if no columns have
     *         been set for a SELECT, or if the table was already supplied by {@code from(...)} or {@code deleteFrom(...)}
     * @throws IllegalArgumentException if {@code expr} is not exactly one CQL table reference, or a column name
     *         staged by {@code select(...)} or {@code delete(...)} (as rendered, so after any {@code @Column} mapping) is a
     *         sub-entity property (for {@code delete(...)}), is blank, contains a CQL comment token, ends inside an
     *         unclosed string literal, quoted identifier or {@code $$} string, or contains a {@code ;} outside quotes and
     *         comments
     */
    @Override
    public CqlBuilder from(final String expr) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendCqlFrom();
        checkCqlTableReference(expr, cs.expr);

        // WHY: a reserved CQL keyword used as a keyspace or table name ("order") is a syntax error unquoted; render it quoted.
        final String tableReference = quoteReservedKeywordsInTableReference(expr);

        if (_op == OperationType.DELETE) {
            // Since abacus-query 4.9.4 every parent from(...) overload rejects a non-SELECT operation (via a private
            // check this class cannot relax), so the CQL column DELETE ("DELETE c1, c2 FROM t") is rendered here.
            // It must not be routed through the parent as a QUERY: that would render SELECT-style "AS" aliases.
            final String tableName = tableReference.trim();

            return mutateAtomically(() -> appendDeleteColumnsAndFromClause(tableName));
        }

        // WHY: for selectFrom(entityClass) the parent renders the entity's whole column list from a text cache that it shares
        // with every other builder of the same naming policy, so those columns never reach the
        // appendColumnName hook that quotes reserved keywords and omits ambiguous automatic aliases. An equal copy of
        // the property list bypasses that cache for just the affected classes, leaving the shared cache untouched.
        if (_entityInfo != null && _propOrColumnNames != null && _propOrColumnNames == QueryUtil.selectPropNames(_entityClass, false, null)
                && (hasReservedKeywordSelectColumn() || CqlColumns.of(_entityClass).hasShadowedAliases())) {
            _propOrColumnNames = new ArrayList<>(_propOrColumnNames);
        }

        return super.from(tableReference);
    }

    /**
     * {@link #hasReservedKeywordColumn(Collection)} of the current entity's full select-property list, memoized per naming
     * policy and entity class: the answer depends only on that list and the class's column mapping, both fixed per class and
     * policy, while scanning every column again cost about as much as the rest of a {@code selectFrom(entityClass)} query.
     */
    private boolean hasReservedKeywordSelectColumn() {
        final AtomicReferenceArray<Boolean> cache = RESERVED_KEYWORD_SELECT_COLUMN_POOL.get(_entityClass);
        final int index = _namingPolicy.ordinal();
        final Boolean cached = cache.get(index);

        if (cached != null) {
            return cached;
        }

        final boolean result = hasReservedKeywordColumn(_propOrColumnNames);
        cache.set(index, result);
        return result;
    }

    /**
     * Returns {@code true} if any of {@code propNames}, rendered as a column of the current entity, is an identifier or
     * dotted identifier chain (of unquoted and quoted parts, as {@code quoteReservedKeywordColumn} reads it) with an
     * unquoted reserved-keyword part.
     *
     * @throws IllegalArgumentException if a rendered column name contains a CQL comment token, ends inside an unclosed
     *         string literal, quoted identifier or {@code $$} string, or contains a {@code ;} outside quotes (the checks of the {@code appendColumnName} hook, which
     *         the parent's cached select list never reaches)
     */
    private boolean hasReservedKeywordColumn(final Collection<String> propNames) {
        for (final String propName : propNames) {
            final String columnName = normalizeColumnName(_propColumnNameMap, propName);

            // Same rule as the appendColumnName hook, which the parent's cached select list bypasses (see from(String)).
            final String rejection = columnTextRejection(columnName, 0, columnName.length());

            if (rejection != null) {
                throw new IllegalArgumentException(rejection);
            }

            int index = 0;

            while (index < columnName.length()) {
                final int partEnd;

                if (columnName.charAt(index) == '"') {
                    // A quoted part ("\"Addr\".desc") is never reserved, but the parts after it may be.
                    partEnd = quotedIdentifierPartEnd(columnName, index, columnName.length());

                    if (partEnd < 0) {
                        break;
                    }
                } else if (isCqlUnquotedNameStart(columnName.charAt(index))) {
                    int unquotedEnd = index + 1;

                    while (unquotedEnd < columnName.length() && isCqlUnquotedNameChar(columnName.charAt(unquotedEnd))) {
                        unquotedEnd++;
                    }

                    if (isReservedCqlKeyword(columnName, index, unquotedEnd)) {
                        return true;
                    }

                    partEnd = unquotedEnd;
                } else {
                    break;
                }

                index = partEnd < columnName.length() && columnName.charAt(partEnd) == '.' ? partEnd + 1 : columnName.length();
            }
        }

        return false;
    }

    // Some query-builder versions validate mapped names before returning the normalized name
    // or writing the column. Apply the same CQL diagnostic as the rendered-column checks below.
    // Inspect only the failing property, so an unused mapping cannot reject a valid statement.
    private static IllegalArgumentException mappedColumnFailure(final Map<String, ColumnInfo> mapping, final String property,
            final IllegalArgumentException failure) {
        if (mapping != null && property != null) {
            final ColumnInfo column = mapping.get(CqlColumns.stripPadding(property));
            if (column != null) {
                final String unclosed = unclosedConstructAtEnd(column.columnName());
                if (unclosed != null) {
                    return new IllegalArgumentException("Column expression must not end inside an unclosed CQL " + unclosed + ": " + column.columnName(),
                            failure);
                }
            }
        }
        return failure;
    }

    @Override
    protected String normalizeColumnName(final ImmutableMap<String, ColumnInfo> propColumnNameMap, final String propName) {
        // The parent passes every word of an expression here. NaN, Infinity, 1h30m and P1Y2M are CQL constants, which SQL does
        // not have: converted, the NaN in "a = NaN" would become a column na_n.
        if (_renderingExpression && isCqlConstantWord(propName) && (propColumnNameMap == null || !propColumnNameMap.containsKey(propName))) {
            return propName;
        }

        try {
            return super.normalizeColumnName(propColumnNameMap, propName);
        } catch (final IllegalArgumentException e) {
            throw mappedColumnFailure(propColumnNameMap, propName, e);
        }
    }

    private static boolean isCqlConstantWord(final String word) {
        final char first = word.isEmpty() ? ' ' : word.charAt(0);

        return first >= '0' && first <= '9' || first == 'P' && ISO_DURATION.matcher(word).matches() || "NaN".equalsIgnoreCase(word)
                || "Infinity".equalsIgnoreCase(word);
    }

    /**
     * Renders a column reference as the parent builder does, then quotes it if it names a reserved CQL keyword.
     *
     * <p>Every column this builder renders (SELECT, INSERT, SET, WHERE, IF, ORDER BY, GROUP BY and DELETE columns, from entity
     * mappings, property names or caller-supplied names) goes through this hook, with two exceptions that repeat text it
     * rendered or would render identically: an entity SELECT with neither reserved columns nor shadowed aliases,
     * which the parent can take from its shared text cache, and the column list of every batch INSERT row after the first,
     * which repeats the first row's. A rendered plain identifier or dotted
     * identifier chain whose part is a reserved CQL keyword ({@code desc}, {@code order}, {@code select}, {@code token},
     * ...) gets that part quoted in lower case ({@code "desc"}), under every naming policy; function calls, expressions,
     * literals, quoted names and aliases are rendered unchanged (see {@code quoteReservedKeywordColumn}).</p>
     *
     * @param entityClass the entity class for resolving sub-entity properties
     * @param entityInfo the bean info for the entity class, or {@code null}
     * @param propColumnNameMap the property-to-column-name mapping
     * @param tableAlias the table alias to prefix the column name, or {@code null}
     * @param propName the property or column name to append; must not be {@code null}
     * @param propAlias the column alias for the SELECT clause, or {@code null}
     * @param withClassAlias whether to prefix the alias with the class alias
     * @param classAlias the class alias to use when {@code withClassAlias} is {@code true}
     * @param isForSelect whether this column is being appended in a SELECT clause (adds an AS alias)
     * @param quotePropAlias whether to wrap the property alias in the identifier quote
     * @throws IllegalStateException if this builder is closed
     * @throws IllegalArgumentException if the parent builder rejects {@code propName} or its alias (see the parent method),
     *         {@code propName} is a sub-entity property and {@code isForSelect} is {@code false}, or the rendered column
     *         reference (after any {@code @Column} mapping) contains a CQL comment token, ends inside an unclosed string
     *         literal, quoted identifier or {@code $$} string, or contains a {@code ;} outside quotes
     */
    @Override
    protected void appendColumnName(final Class<?> entityClass, final BeanInfo entityInfo, final ImmutableMap<String, ColumnInfo> propColumnNameMap,
            final String tableAlias, final String propName, final String propAlias, final boolean withClassAlias, final String classAlias,
            final boolean isForSelect, final boolean quotePropAlias) {
        // Only a select list can hold the several columns a sub-entity property expands to. (Its ORDER BY form with a direction
        // does not reach this hook: see orderBy(String, SortDirection).)
        if (!isForSelect) {
            checkNotSubEntity(propName);
        }

        final int start = _sb.length();

        // The driver's result label must still identify the selected property when a column owns its Java name.
        final boolean omitAlias = isForSelect && !withClassAlias && Strings.isEmpty(propAlias) && entityInfo != null && propName != null
                && CqlColumns.of(entityInfo.clazz).isShadowed(CqlColumns.stripPadding(propName));
        final boolean outerSelectItem = _renderingSelectItem;
        _renderingSelectItem = isForSelect && !withClassAlias;
        _inlineAliasEnd = -1;

        try {
            super.appendColumnName(entityClass, entityInfo, propColumnNameMap, tableAlias, propName, propAlias, withClassAlias, classAlias,
                    isForSelect && !omitAlias, quotePropAlias);
        } catch (final IllegalArgumentException e) {
            _sb.setLength(start);
            throw mappedColumnFailure(propColumnNameMap, propName, e);
        } finally {
            _renderingSelectItem = outerSelectItem;
        }

        if (_inlineAliasEnd >= 0) {
            if (Strings.isEmpty(propAlias)) {
                _sb.setLength(_inlineAliasEnd); // without the label the parent adds to an item it takes for one without an alias
            } else if (quotePropAlias) {
                _sb.setLength(start);
                throw new IllegalArgumentException("SELECT cannot combine an inline alias with a map alias: " + propName);
            }

            _inlineAliasEnd = -1;
        }

        // WHY: checked on the rendered reference, not on the caller's name, so a name mapped by @Column ("it's") is covered as
        // well as a string column name. In a batch INSERT, whose text is scanned per row to add a USING/IF clause, an open quote
        // or a ';' would also put that clause in the wrong place.
        final String rejection = columnTextRejection(_sb, start, _sb.length());

        if (rejection != null) {
            _sb.setLength(start);
            throw new IllegalArgumentException(rejection);
        }

        // WHY: names are rendered unquoted, and Cassandra rejects a reserved keyword there ("SELECT desc FROM t": no viable
        // alternative at input 'desc'). The column names come from the parent's static, shared mapping caches (and static
        // normalizeColumnName), which this class must not alter, so the reference just rendered is rewritten in place;
        // the quoted lower-case name denotes the same column, as CQL folds unquoted names to lower case.
        quoteReservedKeywordColumn(start, isForSelect);
    }

    /**
     * Renders {@code DELETE <columns> FROM <table>} for a column DELETE, mirroring the parent builder's SELECT-list
     * rendering but without SELECT aliases. Must run inside {@code mutateAtomically} so a rejected column name leaves
     * no partial statement behind.
     *
     * @param tableName the single, already validated and trimmed table reference
     * @throws IllegalArgumentException if a column name staged by {@code delete(...)} is a sub-entity property, is blank,
     *         contains a CQL comment token, ends inside an unclosed string literal, quoted identifier or {@code $$} string,
     *         or contains a {@code ;} outside quotes and comments
     */
    private void appendDeleteColumnsAndFromClause(final String tableName) throws IllegalArgumentException {
        appendOperationBeforeFrom(tableName);

        if (N.notEmpty(_propOrColumnNames)) {
            CqlColumns.checkDistinct(_entityClass, _namingPolicy, _propOrColumnNames, mutationKeys(_entityClass));
            int i = 0;

            for (final String columnName : _propOrColumnNames) {
                if (i++ > 0) {
                    _sb.append(_COMMA_SPACE);
                }

                // isForSelect = false: DELETE columns must not carry the SELECT-style "AS" aliases.
                appendColumnName(_entityClass, _entityInfo, _propColumnNameMap, _tableAlias, columnName, null, false, null, false, true);
            }
        }

        _sb.append(_SPACE_FROM_SPACE);
        _sb.append(tableName);

        _hasFromBeenSet = true;
    }

    /**
     * Compatibility overload for the parent SQL API. Cassandra CQL permits exactly one table in a
     * FROM clause, so {@code tableNames} must contain one element.
     *
     * @param tableNames an array containing exactly one table name
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the current operation is not SELECT or DELETE, if no columns have
     *         been set for a SELECT, or if the table was already supplied by {@code from(...)} or {@code deleteFrom(...)}
     * @throws IllegalArgumentException if the array does not contain exactly one CQL table reference, or a column name
     *         staged by {@code select(...)} or {@code delete(...)} (as rendered, so after any {@code @Column} mapping) is a
     *         sub-entity property (for {@code delete(...)}), is blank, contains a CQL comment token, or
     *         ends inside an unclosed string literal, quoted identifier or {@code $$} string, or contains a {@code ;} outside
     *         quotes and comments
     */
    @Override
    public CqlBuilder from(final String... tableNames) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendCqlFrom();
        N.checkArgNotEmpty(tableNames, cs.tableNames);

        if (tableNames.length != 1) {
            throw new IllegalArgumentException("Cassandra CQL FROM requires exactly one table; received: " + tableNames.length);
        }

        return from(tableNames[0]);
    }

    /**
     * Compatibility overload for the parent SQL API. Cassandra CQL permits exactly one table in a
     * FROM clause, so {@code tableNames} must contain one element.
     *
     * @param tableNames a collection containing exactly one table name
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the current operation is not SELECT or DELETE, if no columns have
     *         been set for a SELECT, or if the table was already supplied by {@code from(...)} or {@code deleteFrom(...)}
     * @throws IllegalArgumentException if the collection does not contain exactly one CQL table reference, or a column
     *         name staged by {@code select(...)} or {@code delete(...)} (as rendered, so after any {@code @Column} mapping)
     *         is blank, contains a CQL comment token, or
     *         ends inside an unclosed string literal, quoted identifier or {@code $$} string, or contains a {@code ;} outside
     *         quotes and comments
     */
    @Override
    public CqlBuilder from(final Collection<String> tableNames) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendCqlFrom();
        N.checkArgNotEmpty(tableNames, cs.tableNames);

        if (tableNames.size() != 1) {
            throw new IllegalArgumentException("Cassandra CQL FROM requires exactly one table; received: " + tableNames.size());
        }

        return from(tableNames.iterator().next());
    }

    /**
     * Sets the FROM clause using an entity class.
     * <p>The table name is derived from the entity class per the builder's naming policy.</p>
     *
     * <p>Overridden because the parent SQL builder restricts {@code from(...)} to SELECT statements,
     * while CQL also supports a column list on DELETE ({@code DELETE col1, col2 FROM tbl}), so this
     * builder accepts {@code delete(...).from(...)} chains as well.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String cql = PSC.delete("firstName", "lastName").from(Account.class).where(Filters.eq("id", 1)).build().query();
     * // Output: DELETE first_name, last_name FROM account WHERE id = ?
     * }</pre>
     *
     * @param entityClass the entity class representing the table
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the current operation is not SELECT or DELETE, if no columns have
     *         been set for a SELECT, or if the table was already supplied by {@code from(...)} or {@code deleteFrom(...)}
     * @throws IllegalArgumentException if {@code entityClass} is {@code null} or is not an entity bean class, its derived table name is not
     *         exactly one CQL table reference, or a column name staged by {@code select(...)} or {@code delete(...)} is a
     *         sub-entity property (for {@code delete(...)}), is blank, contains a CQL comment token, or
     *         ends inside an unclosed string literal, quoted identifier or {@code $$} string, or contains a {@code ;} outside
     *         quotes and comments
     */
    @Override
    public CqlBuilder from(final Class<?> entityClass) throws IllegalStateException, IllegalArgumentException {
        return from(entityClass, (String) null);
    }

    /**
     * Sets the FROM clause using an entity class. Cassandra CQL does not support table aliases;
     * this compatibility overload therefore rejects every non-empty {@code alias}.
     *
     * <p>Overridden because the parent SQL builder restricts {@code from(...)} to SELECT statements,
     * while CQL also supports a column list on DELETE ({@code DELETE col1, col2 FROM tbl}), so this
     * builder accepts {@code delete(...).from(...)} chains as well.</p>
     *
     * @param entityClass the entity class representing the table
     * @param alias must be {@code null} or empty
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the current operation is not SELECT or DELETE, if no columns have
     *         been set for a SELECT, or if the table was already supplied by {@code from(...)} or {@code deleteFrom(...)}
     * @throws IllegalArgumentException if {@code entityClass} is {@code null}, {@code alias} is non-empty, {@code entityClass} is not an entity bean class,
     *         its derived table name is not exactly one CQL table reference, or a column name staged by {@code select(...)} or {@code delete(...)}
     *         is a sub-entity property (for {@code delete(...)}), is blank, contains a CQL comment token, ends inside an unclosed string literal, quoted identifier or
     *         {@code $$} string, or contains a {@code ;} outside quotes and comments
     */
    @Override
    public CqlBuilder from(final Class<?> entityClass, final String alias) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendCqlFrom();
        N.checkArgNotNull(entityClass, cs.entityClass);

        if (Strings.isNotEmpty(alias)) {
            throw new IllegalArgumentException("Cassandra CQL does not support table aliases: " + alias);
        }

        // Atomic so that a rejected FROM (e.g. an invalid staged column) does not leave the entity mapping installed.
        return mutateAtomically(() -> {
            setEntityClass(entityClass);
            from(getTableName(entityClass, _namingPolicy));
        });
    }

    /**
     * Sets the FROM clause to one table and associates that table with an entity class for property mapping.
     *
     * <p>Overridden because the parent SQL builder restricts {@code from(...)} to SELECT statements,
     * while CQL also supports a column list on DELETE ({@code DELETE col1, col2 FROM tbl}), so this
     * builder accepts {@code delete(...).from(...)} chains as well.</p>
     *
     * @param expr one table name, optionally keyspace-qualified
     * @param entityClass the entity class for property mapping (may be {@code null}, in which case no
     *        entity-class association is performed)
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the current operation is not SELECT or DELETE, if no columns have
     *         been set for a SELECT, or if the table was already supplied by {@code from(...)} or {@code deleteFrom(...)}
     * @throws IllegalArgumentException if {@code expr} is not exactly one CQL table reference, or a column name
     *         staged by {@code select(...)} or {@code delete(...)} is a sub-entity property of {@code entityClass} (for
     *         {@code delete(...)}), is blank, contains a CQL comment token, or
     *         ends inside an unclosed string literal, quoted identifier or {@code $$} string, or contains a {@code ;} outside
     *         quotes and comments
     */
    @Override
    public CqlBuilder from(final String expr, final Class<?> entityClass) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendCqlFrom();
        checkCqlTableReference(expr, cs.expr);

        // Atomic so that a rejected FROM (e.g. an invalid staged column) does not leave the entity mapping installed.
        return mutateAtomically(() -> {
            if (entityClass != null) {
                setEntityClass(entityClass);
            }

            from(expr);
        });
    }

    /**
     * Unsupported: Cassandra CQL has no derived tables (sub-queries in {@code FROM}) and no table aliases, so this
     * inherited overload always fails instead of rendering {@code FROM (SELECT ...) alias}, which Cassandra rejects.
     * {@code sqlBuilder} is left untouched (it is neither built nor closed).
     *
     * @param sqlBuilder the builder that would supply the derived table
     * @param alias the derived-table alias
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed, the current operation is not SELECT or DELETE, if no
     *         columns have been set for a SELECT, or if the table was already supplied by {@code from(...)} or {@code deleteFrom(...)}
     * @throws IllegalArgumentException otherwise, because CQL does not support a sub-query in the FROM clause
     */
    @Override
    public CqlBuilder from(final CqlBuilder sqlBuilder, final String alias) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendCqlFrom();

        throw new IllegalArgumentException("Cassandra CQL does not support sub-queries (derived tables) in the FROM clause");
    }

    /**
     * Unsupported: Cassandra CQL has no {@code OFFSET} clause, so this inherited overload always fails instead of
     * rendering {@code LIMIT count OFFSET offset}, which Cassandra rejects as a syntax error. It fails for every
     * {@code offset}, including {@code 0}, so that paging code is caught on its first page rather than on its second.
     * Use {@link #limit(int)} and page through the result with the driver's paging state instead.
     *
     * @param count the maximum number of rows to return
     * @param offset the number of rows to skip
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support OFFSET
     */
    @Override
    public CqlBuilder limit(final int count, final int offset) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_OFFSET_NOT_SUPPORTED);
    }

    /**
     * Unsupported: Cassandra CQL has no {@code OFFSET} clause, so this inherited method always fails instead of
     * rendering {@code OFFSET offset}, which Cassandra rejects as a syntax error. Use {@link #limit(int)} and page
     * through the result with the driver's paging state instead.
     *
     * @param offset the number of rows to skip
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support OFFSET
     */
    @Override
    public CqlBuilder offset(final int offset) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_OFFSET_NOT_SUPPORTED);
    }

    /**
     * Unsupported: Cassandra CQL has no {@code OFFSET} clause, so this inherited method always fails instead of
     * rendering {@code OFFSET offset ROWS}, which Cassandra rejects as a syntax error. Use {@link #limit(int)} and
     * page through the result with the driver's paging state instead.
     *
     * @param offset the number of rows to skip
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support OFFSET
     */
    @Override
    public CqlBuilder offsetRows(final int offset) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_OFFSET_NOT_SUPPORTED);
    }

    /**
     * Unsupported: Cassandra CQL has no {@code HAVING} clause, so this inherited overload always fails instead of
     * rendering {@code HAVING expr}, which Cassandra rejects as a syntax error.
     *
     * @param expr the HAVING condition expression
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support HAVING
     */
    @Override
    public CqlBuilder having(final String expr) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_HAVING_NOT_SUPPORTED);
    }

    /**
     * Unsupported: Cassandra CQL has no {@code HAVING} clause, so this inherited overload always fails instead of
     * rendering {@code HAVING condition}, which Cassandra rejects as a syntax error.
     *
     * @param condition the HAVING condition
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support HAVING
     */
    @Override
    public CqlBuilder having(final Condition condition) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_HAVING_NOT_SUPPORTED);
    }

    /**
     * Unsupported: Cassandra CQL has no {@code FETCH} clause, so this inherited method always fails instead of
     * rendering {@code FETCH FIRST count ROWS ONLY}, which Cassandra rejects as a syntax error. Use
     * {@link #limit(int)} instead.
     *
     * @param count the number of rows to fetch
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support FETCH
     */
    @Override
    public CqlBuilder fetchFirstRows(final int count) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_FETCH_NOT_SUPPORTED);
    }

    /**
     * Unsupported: Cassandra CQL has no {@code FETCH} clause, so this inherited method always fails instead of
     * rendering {@code FETCH NEXT count ROWS ONLY}, which Cassandra rejects as a syntax error. Use
     * {@link #limit(int)} instead.
     *
     * @param count the number of rows to fetch
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support FETCH
     */
    @Override
    public CqlBuilder fetchNextRows(final int count) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_FETCH_NOT_SUPPORTED);
    }

    // WHY: the parent renders FOR UPDATE, the set operations and GROUP BY ... ASC/DESC as SQL text; Cassandra has no such
    // syntax and rejected the statement only when it was executed ("mismatched input ... expecting EOF"). Like the
    // OFFSET/HAVING/FETCH overrides above, the methods fail at build time, after the closed-builder check so that a closed
    // builder still reports IllegalStateException first.

    /**
     * Unsupported: Cassandra CQL has no {@code FOR UPDATE} clause (there is no row locking), so this inherited method
     * always fails instead of rendering {@code FOR UPDATE}, which Cassandra rejects as a syntax error. Use a lightweight
     * transaction ({@link #onlyIf(Condition)}, {@link #ifExists()}) for a conditional write instead.
     *
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support FOR UPDATE
     */
    @Override
    public CqlBuilder forUpdate() throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_FOR_UPDATE_NOT_SUPPORTED);
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code UNION}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the results in the
     * application.
     *
     * @param cqlBuilder the right-hand SELECT builder
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support UNION
     */
    @Override
    public CqlBuilder union(final CqlBuilder cqlBuilder) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.UNION));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code UNION}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the results in the
     * application.
     *
     * @param query the right-hand SELECT query
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support UNION
     */
    @Override
    public CqlBuilder union(final String query) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.UNION));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code UNION SELECT ...}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the
     * results in the application.
     *
     * @param propOrColumnNames the columns of the right-hand SELECT
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support UNION
     */
    @Override
    public CqlBuilder unionSelect(final Collection<String> propOrColumnNames) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.UNION));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code UNION ALL}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the results in
     * the application.
     *
     * @param cqlBuilder the right-hand SELECT builder
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support UNION ALL
     */
    @Override
    public CqlBuilder unionAll(final CqlBuilder cqlBuilder) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.UNION_ALL));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code UNION ALL}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the results in
     * the application.
     *
     * @param query the right-hand SELECT query
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support UNION ALL
     */
    @Override
    public CqlBuilder unionAll(final String query) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.UNION_ALL));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code UNION ALL SELECT ...}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the
     * results in the application.
     *
     * @param propOrColumnNames the columns of the right-hand SELECT
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support UNION ALL
     */
    @Override
    public CqlBuilder unionAllSelect(final Collection<String> propOrColumnNames) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.UNION_ALL));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code INTERSECT}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the results in
     * the application.
     *
     * @param cqlBuilder the right-hand SELECT builder
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support INTERSECT
     */
    @Override
    public CqlBuilder intersect(final CqlBuilder cqlBuilder) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.INTERSECT));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code INTERSECT}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the results in
     * the application.
     *
     * @param query the right-hand SELECT query
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support INTERSECT
     */
    @Override
    public CqlBuilder intersect(final String query) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.INTERSECT));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code INTERSECT SELECT ...}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the
     * results in the application.
     *
     * @param propOrColumnNames the columns of the right-hand SELECT
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support INTERSECT
     */
    @Override
    public CqlBuilder intersectSelect(final Collection<String> propOrColumnNames) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.INTERSECT));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code EXCEPT}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the results in
     * the application.
     *
     * @param cqlBuilder the right-hand SELECT builder
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support EXCEPT
     */
    @Override
    public CqlBuilder except(final CqlBuilder cqlBuilder) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.EXCEPT));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code EXCEPT}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the results in
     * the application.
     *
     * @param query the right-hand SELECT query
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support EXCEPT
     */
    @Override
    public CqlBuilder except(final String query) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.EXCEPT));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code EXCEPT SELECT ...}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the
     * results in the application.
     *
     * @param propOrColumnNames the columns of the right-hand SELECT
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support EXCEPT
     */
    @Override
    public CqlBuilder exceptSelect(final Collection<String> propOrColumnNames) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.EXCEPT));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code MINUS}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the results in the
     * application.
     *
     * @param cqlBuilder the right-hand SELECT builder
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support MINUS
     */
    @Override
    public CqlBuilder minus(final CqlBuilder cqlBuilder) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.EXCEPT_MINUS));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code MINUS}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the results in the
     * application.
     *
     * @param query the right-hand SELECT query
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support MINUS
     */
    @Override
    public CqlBuilder minus(final String query) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.EXCEPT_MINUS));
    }

    /**
     * Unsupported: Cassandra CQL has no set operations, so this inherited method always fails instead of rendering
     * {@code MINUS SELECT ...}, which Cassandra rejects as a syntax error. Run each SELECT separately and combine the
     * results in the application.
     *
     * @param propOrColumnNames the columns of the right-hand SELECT
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support MINUS
     */
    @Override
    public CqlBuilder minusSelect(final Collection<String> propOrColumnNames) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(setOperationNotSupported(SK.EXCEPT_MINUS));
    }

    /**
     * Unsupported: Cassandra CQL {@code GROUP BY} lists primary-key columns only and has no {@code ASC}/{@code DESC}, so
     * this inherited overload always fails instead of rendering {@code GROUP BY expr direction}, which Cassandra rejects
     * as a syntax error. Use {@link #groupBy(String...)} and sort with {@link #orderBy(String, SortDirection)} instead.
     *
     * @param expr the column to group by
     * @param direction the sort direction
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL GROUP BY does not support a sort direction
     */
    @Override
    public CqlBuilder groupBy(final String expr, final SortDirection direction) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_GROUP_BY_DIRECTION_NOT_SUPPORTED);
    }

    /**
     * Unsupported: Cassandra CQL {@code GROUP BY} lists primary-key columns only and has no {@code ASC}/{@code DESC}, so
     * this inherited overload always fails instead of rendering {@code GROUP BY a direction, b direction}, which Cassandra
     * rejects as a syntax error. Use {@link #groupBy(Collection)} and sort with {@link #orderBy(Collection, SortDirection)}
     * instead.
     *
     * @param propOrColumnNames the columns to group by
     * @param direction the sort direction
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL GROUP BY does not support a sort direction
     */
    @Override
    public CqlBuilder groupBy(final Collection<String> propOrColumnNames, final SortDirection direction)
            throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_GROUP_BY_DIRECTION_NOT_SUPPORTED);
    }

    /**
     * Unsupported: Cassandra CQL {@code GROUP BY} lists primary-key columns only and has no {@code ASC}/{@code DESC}, so
     * this inherited overload always fails instead of rendering {@code GROUP BY a direction, b direction}, which Cassandra
     * rejects as a syntax error. Use {@link #groupBy(String...)} and sort with {@link #orderBy(Map)} instead.
     *
     * @param groupings the columns to group by with their sort directions
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL GROUP BY does not support a sort direction
     */
    @Override
    public CqlBuilder groupBy(final Map<String, SortDirection> groupings) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_GROUP_BY_DIRECTION_NOT_SUPPORTED);
    }

    // WHY: the parent renders a sub-entity property with a direction through a private method, one direction per expanded
    // column, so the appendColumnName hook cannot reject it. Every directional ORDER BY method ends in one of these three
    // overloads. The keys are checked after the parent has run, so its state and argument errors keep precedence.

    /**
     * {@inheritDoc}
     *
     * @param direction the sort direction
     * @throws IllegalArgumentException if the parent builder rejects an argument, or {@code expr} is a sub-entity property
     */
    @Override
    public CqlBuilder orderBy(final String expr, final SortDirection direction) throws IllegalStateException, IllegalArgumentException {
        if (!hasSubEntityProperties()) {
            return super.orderBy(expr, direction);
        }

        assertNotClosed();

        return mutateAtomically(() -> {
            super.orderBy(expr, direction);
            checkNotSubEntity(expr);
        });
    }

    /**
     * {@inheritDoc}
     *
     * @param direction the sort direction, appended after each column
     * @throws IllegalArgumentException if the parent builder rejects an argument, or a column is a sub-entity property
     */
    @Override
    public CqlBuilder orderBy(final Collection<String> propOrColumnNames, final SortDirection direction)
            throws IllegalStateException, IllegalArgumentException {
        if (!hasSubEntityProperties()) {
            return super.orderBy(propOrColumnNames, direction);
        }

        assertNotClosed();
        final List<String> columns = propOrColumnNames == null ? null : new ArrayList<>(propOrColumnNames);

        return mutateAtomically(() -> {
            super.orderBy(columns, direction);
            columns.forEach(this::checkNotSubEntity);
        });
    }

    /**
     * {@inheritDoc}
     *
     * @param orders the columns and their sort directions
     * @throws IllegalArgumentException if the parent builder rejects an argument, or a column is a sub-entity property
     */
    @Override
    public CqlBuilder orderBy(final Map<String, SortDirection> orders) throws IllegalStateException, IllegalArgumentException {
        if (!hasSubEntityProperties()) {
            return super.orderBy(orders);
        }

        assertNotClosed();

        return mutateAtomically(() -> {
            super.orderBy(orders);
            orders.keySet().forEach(this::checkNotSubEntity);
        });
    }

    // WHY: the parent renders SQL's "DISTINCT ON (...)" (PostgreSQL) and MySQL's "DISTINCTROW", and Cassandra's grammar has
    // only a plain DISTINCT ("no viable alternative at input 'ON'" / "... at input 'a'" from the 5.0 parser), so the
    // statement failed only when it was executed. Rejected like the other SQL-only clause methods above.

    /**
     * Unsupported: Cassandra CQL has no {@code DISTINCT ON (...)}, so this inherited method always fails instead of
     * rendering {@code SELECT DISTINCT ON (expressions) ...}, which Cassandra rejects as a syntax error. It fails for every
     * argument, including a blank one (which the parent would render as a plain {@code DISTINCT}). Use {@link #distinct()},
     * which CQL allows on partition key and static columns only.
     *
     * @param expressions the DISTINCT ON expressions
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support DISTINCT ON
     */
    @Override
    public CqlBuilder distinctOn(final String expressions) throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_DISTINCT_ON_NOT_SUPPORTED);
    }

    /**
     * Unsupported: Cassandra CQL has no {@code DISTINCTROW} (a MySQL synonym of {@code DISTINCT}), so this inherited method
     * always fails instead of rendering {@code SELECT DISTINCTROW ...}, which Cassandra rejects as a syntax error. Use
     * {@link #distinct()}, which CQL allows on partition key and static columns only.
     *
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support DISTINCTROW
     */
    @Override
    public CqlBuilder distinctRow() throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException(MSG_DISTINCTROW_NOT_SUPPORTED);
    }

    /**
     * Sets a raw SELECT modifier (such as {@code DISTINCT} or {@code JSON}), rendered right after {@code SELECT}.
     *
     * <p>The modifier is checked like a raw expression ({@code where(String)}), whether it is set before or after
     * {@code from(...)}. A modifier that contains nothing but comments, ends inside an unclosed block comment, string literal,
     * quoted identifier or {@code $$} string, or contains a {@code ;} outside quotes and comments is rejected. Set after
     * {@code from(...)}, the modifier is inserted into the rendered statement as written, without its leading and trailing
     * whitespace, so one ending in an unterminated {@code --} or {@code //} line comment is followed by a line break there
     * (otherwise the comment would swallow the select list); set before, it is rendered later with the raw-expression rules
     * of {@code where(String)}: its comments are dropped and its identifier tokens are normalized by the naming policy
     * ({@code "JSON"} renders {@code json} under {@code PSC}, the same keyword to CQL).</p>
     *
     * @param selectModifier the modifier; {@code null} or empty sets nothing
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, is not a SELECT statement, or already has a modifier
     * @throws IllegalArgumentException if {@code selectModifier} is blank (but not empty), contains nothing but comments,
     *         ends inside an unclosed CQL block comment, string literal, quoted identifier or {@code $$} string, or contains a
     *         {@code ;} outside quotes and comments; the builder is then left unchanged
     */
    @Override
    public CqlBuilder selectModifier(final String selectModifier) throws IllegalStateException, IllegalArgumentException {
        assertNotClosed();

        if (Strings.isBlank(selectModifier) || _op != OperationType.QUERY || _isForConditionOnly || Strings.isNotEmpty(_selectModifier)) {
            // The parent's null/empty no-op, its blank rejection and its state checks (IllegalStateException) come first.
            return super.selectModifier(selectModifier);
        }

        // WHY: set before from(), the modifier is rendered through appendStringExpr, which applies these checks; set after it,
        // the parent inserts it into the statement directly (appendSqlFragment), so "DISTINCT;" rendered "SELECT DISTINCT; a
        // FROM t", an open quote swallowed the select list, and "DISTINCT -- c" commented it out. The same checks now run first,
        // in both orders, so the outcome no longer depends on the call order.
        if (isBlankOutsideComments(selectModifier)) {
            throw new IllegalArgumentException("Select modifier must contain more than comments: " + selectModifier);
        }

        final String unclosed = unclosedConstructAtEnd(selectModifier);

        if (unclosed != null) {
            throw new IllegalArgumentException("Select modifier must not end inside an unclosed CQL " + unclosed + ": " + selectModifier);
        }

        if (containsTopLevelSemicolon(selectModifier, 0, selectModifier.length())) {
            throw new IllegalArgumentException("Select modifier must not contain a ';' statement separator: " + selectModifier);
        }

        return super.selectModifier(_selectKeywordEndIdx >= 0 && endsInLineComment(selectModifier) ? selectModifier + '\n' : selectModifier);
    }

    /**
     * Unsupported: Cassandra CQL has no subqueries, so this inherited method always fails instead of snapshotting this
     * builder as an SQL {@link SubQuery}.
     *
     * @return never returns normally
     * @throws IllegalStateException if this builder is closed
     * @throws UnsupportedOperationException otherwise, because CQL does not support subqueries
     */
    @Override
    public SubQuery toSubQuery() throws IllegalStateException, UnsupportedOperationException {
        assertNotClosed();

        throw new UnsupportedOperationException("Cassandra CQL does not support subqueries");
    }

    /**
     * Applies the parent builder's clause-placement checks, after rejecting a {@code LIMIT} or {@code ORDER BY} clause on an
     * UPDATE or DELETE statement. Every {@code limit(count)} and {@code orderBy(...)} call, and every appended {@code Limit}
     * or {@code OrderBy} clause (standalone or inside a {@code Criteria}), claims its clause slot here before it renders.
     *
     * @param op the clause keyword being claimed (for example {@code "LIMIT"} or {@code "ORDER BY"})
     * @throws IllegalStateException if this builder is closed, {@code op} is {@code LIMIT} or {@code ORDER BY} and this is an
     *         UPDATE or DELETE statement, or the parent builder rejects the clause at the builder's current position
     */
    @Override
    protected void checkIfAlreadyCalled(final String op) throws IllegalStateException {
        assertNotClosed();

        // WHY: the parent accepts LIMIT and ORDER BY on UPDATE/DELETE (a MySQL extension) and rendered "UPDATE t SET a = ?
        // WHERE id = ? LIMIT 5" / "DELETE FROM t WHERE id = ? ORDER BY a", which Cassandra rejects ("mismatched input 'LIMIT'
        // expecting EOF"): CQL UPDATE/DELETE end with the WHERE and IF clauses. Same exception and wording as the parent's
        // rejection of GROUP BY/HAVING on those statements.
        if ((_op == OperationType.UPDATE || _op == OperationType.DELETE) && (SK.LIMIT.equals(op) || SK.ORDER_BY.equals(op))) {
            throw new IllegalStateException(
                    "'" + op + "' is only valid for SELECT statements in Cassandra CQL; " + opCqlKeyword() + " has no " + op + " clause");
        }

        super.checkIfAlreadyCalled(op);
    }

    /**
     * Appends {@code condition} exactly as the parent builder does, after rejecting a condition that would render a
     * clause Cassandra CQL does not have: a HAVING clause ({@code Filters.having(...)}), a set-operation clause
     * ({@code Filters.union(...)}, {@code unionAll(...)}, {@code intersect(...)}, {@code except(...)} or
     * {@code minus(...)}), a {@code GroupBy} clause whose sort list carries a direction ({@code Filters.groupByDesc(...)},
     * {@code Filters.groupBy(name, direction)}, ...), a {@link Limit} that skips rows, such as {@code Filters.limit(10, 20)}
     * or {@code Filters.limit("LIMIT 10 OFFSET 20")}, or a {@link Criteria} carrying any of them or a {@code DISTINCT ON (...)}
     * or {@code DISTINCTROW} select modifier ({@code Criteria.builder().distinctOn(...)}/{@code distinctRow()}). A numeric
     * {@code Limit} whose offset is zero ({@code Filters.limit(10, 0)}) renders a plain {@code LIMIT count} and is accepted,
     * whereas an expression naming an offset, even a zero one, such as {@code Filters.limit("LIMIT 10 OFFSET 0")} or
     * {@code Filters.limit("0, 10")}, is rejected. The check runs before anything is rendered, so a rejected
     * condition leaves this builder unchanged. {@code appendIf(...)} and {@code appendIfOrElse(...)} append through this
     * method.
     *
     * @param condition the condition, clause or {@code Criteria} to append; must not be {@code null}
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, or the parent builder cannot append the condition at
     *         the builder's current position (for example a clause that was already specified), or it is (or a
     *         {@code Criteria} carries) a {@code Limit} or {@code OrderBy} clause and this is an UPDATE or DELETE statement
     * @throws IllegalArgumentException if {@code condition} is {@code null}, or it or a nested condition is not
     *         supported by CQL (see {@link #appendCondition(Condition)}), or it would render a HAVING, OFFSET,
     *         {@code FETCH ... ROWS ONLY}, FOR UPDATE, set-operation, {@code GROUP BY ... ASC/DESC}, {@code DISTINCT ON}
     *         or {@code DISTINCTROW} clause (the same exception {@code where(...)} throws for such a condition)
     */
    @Override
    public CqlBuilder append(final Condition condition) throws IllegalStateException, IllegalArgumentException {
        assertNotClosed();

        if (condition != null) {
            checkNoUnsupportedClause(condition);
        }

        return super.append(condition);
    }

    /**
     * Appends the raw CQL fragment {@code expr} as the parent builder does: as written, with no naming-policy conversion
     * and no other CQL syntax validation, a separating space being inserted when neither side has one. A fragment ending
     * inside a {@code --} or {@code //} line comment is followed by a line break, so the comment cannot swallow what is
     * written after it, and a statement ending in it is still valid CQL (a CQL line comment must end with a line break).
     * Before anything is written, a fragment is rejected that contains a {@code ;} statement separator outside quotes and
     * comments (a trailing one included), or ends inside an unclosed string literal, quoted identifier, {@code $$} string
     * or block comment (read as CQL reads it: a quote is escaped only by doubling, so {@code 'C:\'} is a complete literal);
     * each fragment must be complete on its own, a literal cannot be split across two {@code append} calls. A fragment
     * holding only comments is accepted. {@code appendIf(boolean, String)} and
     * {@code appendIfOrElse(boolean, String, String)} append through this method.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String cql = PSC.select("a").from("t").where("a = 1").append("ALLOW FILTERING").build().query();
     * // Output: SELECT a FROM t WHERE a = 1 ALLOW FILTERING
     *
     * PSC.select("a").from("t").append("WHERE a = 1;");   // throws IllegalArgumentException
     * PSC.select("a").from("t").append("WHERE a = 'x");   // throws IllegalArgumentException
     * }</pre>
     *
     * @param expr the raw CQL fragment to append
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, or the statement prefix cannot be rendered yet (see the
     *         parent builder's {@code append(String)})
     * @throws IllegalArgumentException if {@code expr} is {@code null}, empty, or blank, contains a {@code ;} outside quotes
     *         and comments, or ends inside an unclosed CQL string literal, quoted identifier, {@code $$} string or block
     *         comment; the builder is then left unchanged
     */
    @Override
    public CqlBuilder append(final String expr) throws IllegalStateException, IllegalArgumentException {
        assertNotClosed();

        // WHY: the parent emits the fragment as written and scans with SQL lexical rules (\' escapes, backtick
        // quotes, no $$ strings, no // comments), which would miss unclosed CQL block comments or ';' separators
        // following CQL-specific constructs such as 'C:\', $$'$$, // ', or backticks. Run the CQL-aware scanner for
        // every unclosed construct (including block comments) and top-level ';' inside a checkpoint after init, so an
        // error init reports still takes precedence and whatever init emitted is undone on failure.
        if (expr != null && !Strings.isBlank(expr)) {
            final String unclosed = unclosedConstructAtEnd(expr);
            final String error;

            if (unclosed != null) {
                error = "Appended CQL fragment must not end inside an unclosed CQL " + unclosed + ": " + expr;
            } else if (containsTopLevelSemicolon(expr, 0, expr.length())) {
                error = "Appended CQL fragment must not contain a ';' statement separator: " + expr;
            } else {
                error = null;
            }

            if (error != null) {
                mutateAtomically(() -> {
                    init(true);
                    throw new IllegalArgumentException(error);
                });
            }
        }

        super.append(expr);

        // WHY: a CQL line comment ends only at a line break: Cassandra rejects a statement that ends inside one ("mismatched
        // character '<EOF>'"), and reads everything written after it on the same line as part of the comment. The parent
        // breaks the line after a fragment's trailing line comment only for the '--' it knows as a comment opener, so
        // append("// c") made build() return a statement the server rejects, append("// c").set(...) rendered
        // "SET a = ? // c, b = ?" (the server dropped "b" without an error) and append("// c").append("LIMIT 5") lost the
        // LIMIT. Break the line right after the fragment, as the parent does for '--' (whose break is already there then);
        // appendIf/appendIfOrElse append through here. Adding a character cannot fail, so no checkpoint is needed.
        if (endsInLineComment(expr) && _sb.charAt(_sb.length() - 1) != '\n') {
            _sb.append('\n');
        }

        return this;
    }

    /**
     * The parent's {@code append(Condition)} renders HAVING, OFFSET, the set operations and {@code GROUP BY ... ASC/DESC}
     * without going through the overridden {@code having(...)}/{@code union(...)}/{@code groupBy(...)} methods, and renders
     * an out-of-{@code int}-range {@code Limit} expression verbatim (without {@code limit(int, int)}), so those conditions
     * are rejected up front. The method itself is supported, only the argument is not, hence IllegalArgumentException (as
     * {@code where(...)} reports the same conditions). There is no FOR UPDATE condition class in abacus-query; a
     * hand-rolled {@code Cell} with that operator is rejected here all the same.
     */
    private static void checkNoUnsupportedClause(final Condition condition) throws IllegalArgumentException {
        final Operator operator = condition.operator();

        if (operator == Operator.HAVING) {
            throw new IllegalArgumentException(MSG_HAVING_NOT_SUPPORTED);
        }

        if (operator == Operator.FOR_UPDATE) {
            throw new IllegalArgumentException(MSG_FOR_UPDATE_NOT_SUPPORTED);
        }

        if (isSetOperation(operator)) {
            throw new IllegalArgumentException(setOperationNotSupported(operator.toString()));
        }

        if (condition instanceof final Criteria criteria) {
            if (criteria.having() != null) {
                throw new IllegalArgumentException(MSG_HAVING_NOT_SUPPORTED);
            }

            if (!criteria.setOperations().isEmpty()) {
                throw new IllegalArgumentException(setOperationNotSupported(criteria.setOperations().get(0).operator().toString()));
            }

            // The parent splices a Criteria select modifier into the SELECT prefix without calling distinctOn()/distinctRow().
            final String selectModifier = criteria.selectModifier();

            if (selectModifier != null && DISTINCT_ON_MODIFIER.matcher(selectModifier).find()) {
                throw new IllegalArgumentException(MSG_DISTINCT_ON_NOT_SUPPORTED);
            }

            if (selectModifier != null && DISTINCTROW_MODIFIER.matcher(selectModifier).find()) {
                throw new IllegalArgumentException(MSG_DISTINCTROW_NOT_SUPPORTED);
            }

            if (criteria.groupBy() != null) {
                checkNoUnsupportedClause(criteria.groupBy());
            }

            if (criteria.limit() != null) {
                checkNoUnsupportedClause(criteria.limit());
            }
        } else if (operator == Operator.GROUP_BY && condition instanceof final Clause groupBy) {
            // A GroupBy built with a SortDirection holds an SqlExpression such as "a ASC, b DESC"; the parent renders that
            // sort list verbatim. Plain groupBy("a", "b") ("a, b") is CQL and passes.
            if (hasSortDirection(groupBy.condition())) {
                throw new IllegalArgumentException(MSG_GROUP_BY_DIRECTION_NOT_SUPPORTED);
            }
        } else if (condition instanceof final Limit limit) {
            // offset() cannot tell: it is 0 for an unresolved (out-of-int-range) Limit whatever its expression skips, and for
            // "LIMIT 10 OFFSET 0", whose explicit offset the parent renders through limit(count, offset).
            if (limit.offsetLiteral() != null) {
                throw new IllegalArgumentException(MSG_OFFSET_NOT_SUPPORTED);
            }

            // A resolved FETCH expression renders a plain LIMIT; an unresolved one is rendered verbatim.
            final String expr = limit.isResolved() ? null : limit.expression();

            if (expr != null && Strings.containsIgnoreCase(expr, "FETCH")) {
                throw new IllegalArgumentException(MSG_FETCH_NOT_SUPPORTED);
            }
        }
    }

    private static boolean isSetOperation(final Operator operator) {
        return operator == Operator.UNION || operator == Operator.UNION_ALL || operator == Operator.INTERSECT || operator == Operator.EXCEPT
                || operator == Operator.MINUS;
    }

    /**
     * @param keyword the rejected set-operation keyword ({@code UNION}, {@code UNION ALL}, {@code INTERSECT}, {@code EXCEPT} or {@code MINUS})
     * @return the message of the exception rejecting it
     */
    private static String setOperationNotSupported(final String keyword) {
        return MSG_SET_OPERATION_NOT_SUPPORTED_PREFIX + keyword + MSG_SET_OPERATION_NOT_SUPPORTED_SUFFIX;
    }

    /**
     * Tells whether a GROUP BY sort list carries a direction. The {@code Filters.groupBy(...)} factories store the list as an
     * {@link SqlExpression} ({@code "a ASC, b DESC"}). Only an unquoted {@code ASC} or {@code DESC} as the last token
     * of a top-level item is a direction. Comments and whitespace may surround it, and commas and parentheses
     * in quotes or comments cannot split an item or hide a direction.
     *
     * @param sortList the condition held by the GroupBy clause
     * @return {@code true} if at least one item ends with a sort direction
     */
    private static boolean hasSortDirection(final Condition sortList) {
        if (sortList == null) {
            return false;
        }

        final String text = sortList instanceof final SqlExpression expression ? expression.literal() : sortList.toString();

        if (Strings.isBlank(text)) {
            return false;
        }

        int depth = 0;
        boolean hasItemToken = false;
        boolean afterDot = false;
        boolean endsWithDirection = false;

        for (int i = 0, len = text.length(); i < len; i++) {
            final char ch = text.charAt(i);

            if (Character.isWhitespace(ch) || Character.isSpaceChar(ch)) {
                continue;
            }

            if (text.startsWith("--", i) || text.startsWith("//", i)) {
                i = skipLineComment(text, i, len);
            } else if (text.startsWith("/*", i)) {
                i = skipBlockComment(text, i, len);
            } else if (ch == '\'' || ch == '"') {
                i = skipQuoted(text, i, ch);
                if (depth == 0) {
                    hasItemToken = true;
                    afterDot = false;
                }
                endsWithDirection = false;
            } else if (text.startsWith("$$", i)) {
                i = skipDollarQuoted(text, i);
                if (depth == 0) {
                    hasItemToken = true;
                    afterDot = false;
                }
                endsWithDirection = false;
            } else if (ch == '(') {
                if (depth == 0) {
                    hasItemToken = true;
                    afterDot = false;
                }
                depth++;
                endsWithDirection = false;
            } else if (ch == ')') {
                // Guard against an unmatched ')' driving depth negative and disabling checks on subsequent items.
                if (depth > 0) {
                    depth--;
                }
                if (depth == 0) {
                    hasItemToken = true;
                    afterDot = false;
                }
                endsWithDirection = false;
            } else if (depth == 0 && ch == ',') {
                if (endsWithDirection) {
                    return true;
                }
                hasItemToken = false;
                afterDot = false;
            } else if (depth == 0 && ch == '.') {
                afterDot = true;
                endsWithDirection = false;
            } else if (depth == 0 && isCqlUnquotedNameChar(ch)) {
                final int start = i;

                while (i + 1 < len && isCqlUnquotedNameChar(text.charAt(i + 1))) {
                    i++;
                }

                final int size = i - start + 1;
                // A lone column named asc/desc (or dotted field such as addr.desc) is a valid identifier, not a sort direction.
                endsWithDirection = hasItemToken && !afterDot
                        && ((size == 3 && text.regionMatches(true, start, "ASC", 0, size)) || (size == 4 && text.regionMatches(true, start, "DESC", 0, size)));
                hasItemToken = true;
                afterDot = false;
            } else {
                if (depth == 0) {
                    hasItemToken = true;
                    afterDot = false;
                }
                endsWithDirection = false;
            }
        }

        return endsWithDirection;
    }

    /**
     * Compatibility override of the parent SQL builder's protected entity-class-plus-tables hook. Cassandra CQL
     * permits exactly one table in a FROM clause, so {@code tableNames} must contain one element; installing the
     * entity mapping and rendering the FROM clause are atomic.
     *
     * <p>Overridden because the parent version accepts only SELECT statements, while CQL also supports a column list
     * on DELETE ({@code DELETE col1, col2 FROM tbl}).</p>
     *
     * @param entityClass the entity class for property mapping
     * @param tableNames a collection containing exactly one table name
     * @return this CqlBuilder instance for method chaining
     * @throws IllegalStateException if this builder is closed, the current operation is not SELECT or DELETE, if no columns have
     *         been set for a SELECT, or if the table was already supplied by {@code from(...)} or {@code deleteFrom(...)}
     * @throws IllegalArgumentException if {@code entityClass} is {@code null}, the collection does not contain exactly one
     *         CQL table reference, or a column name staged by {@code select(...)} or {@code delete(...)} is blank,
     *         contains a CQL comment token, ends inside an unclosed string literal, quoted identifier or {@code $$}
     *         string, or contains a {@code ;} outside quotes and comments
     */
    @Override
    protected CqlBuilder from(final Class<?> entityClass, final Collection<String> tableNames) throws IllegalStateException, IllegalArgumentException {
        checkCanAppendCqlFrom();
        N.checkArgNotNull(entityClass, cs.entityClass);

        return mutateAtomically(() -> {
            setEntityClass(entityClass);
            from(tableNames);
        });
    }

    /**
     * @throws IllegalArgumentException if {@code tableReference} is null, empty, or does not identify exactly one optionally keyspace-qualified
     *         CQL table
     */
    private static void checkCqlTableReference(final String tableReference, final String argName) throws IllegalArgumentException {
        N.checkArgNotEmpty(tableReference, argName);

        final int len = tableReference.length();
        int index = skipWhitespace(tableReference, 0);
        index = skipCqlTableNamePart(tableReference, index);

        if (index >= 0) {
            index = skipWhitespace(tableReference, index);

            if (index < len && tableReference.charAt(index) == '.') {
                index = skipWhitespace(tableReference, index + 1);
                index = skipCqlTableNamePart(tableReference, index);

                if (index >= 0) {
                    index = skipWhitespace(tableReference, index);
                }
            }
        }

        if (index != len) {
            throw new IllegalArgumentException(
                    argName + " must be one CQL table name (optionally keyspace-qualified); aliases, joins, subqueries, and multiple tables are not supported: "
                            + tableReference);
        }
    }

    private static int skipWhitespace(final String str, int index) {
        while (index < str.length() && Character.isWhitespace(str.charAt(index))) {
            index++;
        }

        return index;
    }

    private static int skipCqlTableNamePart(final String tableReference, final int startIndex) {
        if (startIndex >= tableReference.length()) {
            return -1;
        }

        if (tableReference.charAt(startIndex) == '"') {
            return quotedIdentifierPartEnd(tableReference, startIndex, tableReference.length());
        }

        if (!isCqlUnquotedNameStart(tableReference.charAt(startIndex))) {
            return -1;
        }

        int index = startIndex + 1;

        while (index < tableReference.length() && isCqlUnquotedNameChar(tableReference.charAt(index))) {
            index++;
        }

        return index;
    }

    private static boolean isCqlUnquotedNameStart(final char ch) {
        return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z';
    }

    private static boolean isCqlUnquotedNameChar(final char ch) {
        return isCqlUnquotedNameStart(ch) || ch >= '0' && ch <= '9' || ch == '_';
    }

    /**
     * Returns {@code true} if {@code text[start, end)} spells, in any case, one of {@link #RESERVED_CQL_KEYWORDS}.
     *
     * @param text the text holding an unquoted identifier
     * @param start the inclusive start of the identifier
     * @param end the exclusive end of the identifier
     * @return whether the identifier is a reserved CQL keyword that must be quoted
     */
    private static boolean isReservedCqlKeyword(final CharSequence text, final int start, final int end) {
        final int len = end - start;

        if (len < 2 || len > 12) {
            return false;
        }

        // Callers have already validated the unquoted ASCII identifier. Compare directly in the source range,
        // folding ASCII letters by setting bit 5, to avoid a temporary char array and String for every column.
        final String[] candidates = RESERVED_CQL_KEYWORDS[(text.charAt(start) | 0x20) - 'a'];

        if (candidates != null) {
            for (final String keyword : candidates) {
                if (len == keyword.length()) {
                    int i = 1;

                    while (i < len && (text.charAt(start + i) | 0x20) == keyword.charAt(i)) {
                        i++;
                    }

                    if (i == len) {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    /**
     * Returns {@code tableReference} (already validated by {@link #checkCqlTableReference(String, String)}) with every
     * unquoted keyspace or table part that is a reserved CQL keyword replaced by the quoted lower-case name, for example
     * {@code ks.order} becomes {@code ks."order"}; returns the same instance if no part is reserved.
     *
     * @param tableReference one table name, optionally keyspace-qualified, possibly with surrounding whitespace
     * @return the table reference to render
     */
    private static String quoteReservedKeywordsInTableReference(final String tableReference) {
        StringBuilder result = null;
        int copiedThrough = 0;
        int index = skipWhitespace(tableReference, 0);

        for (int part = 0; part < 2 && index < tableReference.length(); part++) {
            final int partEnd = skipCqlTableNamePart(tableReference, index);

            if (partEnd < 0) {
                break;
            }

            if (tableReference.charAt(index) != '"' && isReservedCqlKeyword(tableReference, index, partEnd)) {
                if (result == null) {
                    result = new StringBuilder(tableReference.length() + 4);
                }

                result.append(tableReference, copiedThrough, index)
                        .append('"')
                        .append(tableReference.substring(index, partEnd).toLowerCase(Locale.ROOT))
                        .append('"');
                copiedThrough = partEnd;
            }

            index = skipWhitespace(tableReference, partEnd);

            if (index >= tableReference.length() || tableReference.charAt(index) != '.') {
                break;
            }

            index = skipWhitespace(tableReference, index + 1);
        }

        return result == null ? tableReference : result.append(tableReference, copiedThrough, tableReference.length()).toString();
    }

    /**
     * Quotes the reserved-keyword parts of the column reference rendered at {@code _sb[start, end)} by
     * {@link #appendColumnName(Class, BeanInfo, ImmutableMap, String, String, String, boolean, String, boolean, boolean)}.
     *
     * <p>The rendered text is changed only when it is an identifier or dotted identifier chain whose parts are unquoted or
     * quoted identifiers (a column, or a UDT field such as {@code addr.desc} or {@code "Addr".desc}), in a SELECT list
     * optionally followed by {@code " AS "} and one alias token. Then every unquoted part that is a reserved CQL keyword
     * becomes its quoted lower-case name ({@code desc}, {@code DESC} and {@code Desc} all become {@code "desc"}, the column
     * an unquoted name denotes, since CQL folds unquoted names to lower case); quoted parts are kept as written. Anything
     * else is kept exactly as rendered: a function call ({@code token(id)}, {@code writetime(desc)}), an expression, a
     * literal, a quoted name, {@code *}, a multi-column sub-entity expansion, and every alias.</p>
     *
     * @param start the buffer index at which the column reference starts
     * @param isForSelect whether the reference is a SELECT-list item (the only position where the builder renders an alias)
     */
    private void quoteReservedKeywordColumn(final int start, final boolean isForSelect) {
        final int end = _sb.length();
        int[] reservedParts = null; // start/end pairs
        int reservedCount = 0;
        int index = start;

        while (true) {
            if (index >= end) {
                return; // a chain ending in '.': leave it
            }

            int partEnd;

            if (_sb.charAt(index) == '"') {
                // WHY: a quoted part is kept as written, but the chain goes on, as in a table reference
                // (quoteReservedKeywordsInTableReference): the field of "Addr".desc is still a bare reserved keyword.
                partEnd = quotedIdentifierPartEnd(_sb, index, end);

                if (partEnd < 0) {
                    return; // an empty or unterminated quoted part: leave it
                }
            } else if (!isCqlUnquotedNameStart(_sb.charAt(index))) {
                return; // not an identifier chain: leave it
            } else {
                partEnd = index + 1;

                while (partEnd < end && isCqlUnquotedNameChar(_sb.charAt(partEnd))) {
                    partEnd++;
                }
            }

            if (_sb.charAt(index) != '"' && isReservedCqlKeyword(_sb, index, partEnd)) {
                if (reservedParts == null) {
                    reservedParts = new int[4];
                } else if (reservedParts.length == reservedCount * 2) {
                    reservedParts = Arrays.copyOf(reservedParts, reservedParts.length * 2);
                }

                reservedParts[reservedCount * 2] = index;
                reservedParts[reservedCount * 2 + 1] = partEnd;
                reservedCount++;
            }

            if (partEnd < end && _sb.charAt(partEnd) == '.') {
                index = partEnd + 1;
            } else {
                index = partEnd;
                break;
            }
        }

        if (reservedCount == 0 || (index != end && !(isForSelect && isSingleAliasSuffix(index, end)))) {
            return;
        }

        for (int i = reservedCount - 1; i >= 0; i--) {
            final int partStart = reservedParts[i * 2];
            final int partEnd = reservedParts[i * 2 + 1];

            _sb.replace(partStart, partEnd, '"' + _sb.substring(partStart, partEnd).toLowerCase(Locale.ROOT) + '"');
        }
    }

    /**
     * Returns the index just past the non-empty quoted identifier ({@code "..."}, in which {@code ""} stands for one quote)
     * that starts at {@code text[index]}, or {@code -1} if it is empty or not closed before {@code end}.
     */
    private static int quotedIdentifierPartEnd(final CharSequence text, final int index, final int end) {
        final int closingQuote = findClosingCqlQuote(text, index, end, '"');
        return closingQuote > index + 1 ? closingQuote + 1 : -1;
    }

    /**
     * Returns {@code true} if {@code _sb[index, end)} is {@code " AS "} followed by exactly one alias token: a quoted
     * identifier (with doubled quotes inside) ending at {@code end}, or a non-empty run without whitespace, commas or
     * parentheses.
     */
    private boolean isSingleAliasSuffix(final int index, final int end) {
        if (end - index <= SPACE_AS_SPACE_LENGTH || !matchesAt(_sb, " AS ", index, end)) {
            return false;
        }

        final int aliasStart = index + SPACE_AS_SPACE_LENGTH;

        if (_sb.charAt(aliasStart) == '"') {
            return findClosingCqlQuote(_sb, aliasStart, end, '"') == end - 1;
        }

        for (int i = aliasStart; i < end; i++) {
            final char ch = _sb.charAt(i);

            if (Character.isWhitespace(ch) || ch == ',' || ch == '(' || ch == ')' || ch == '"') {
                return false;
            }
        }

        return true;
    }

    /**
     * Validates the structural preconditions for the overridden {@code from(...)} entry points.
     * Mirrors the parent builder's checks except that DELETE is also accepted: CQL supports
     * {@code DELETE col1, col2 FROM tbl}, while the parent treats {@code from(...)} as SELECT-only.
     * @throws IllegalStateException if this builder is closed, its operation is neither SELECT nor DELETE, FROM was already specified
     *         (for a DELETE, also by {@code deleteFrom(...)}), or a SELECT has no staged columns
     */
    private void checkCanAppendCqlFrom() throws IllegalStateException {
        assertNotClosed();

        if (_op != OperationType.QUERY && _op != OperationType.DELETE) {
            throw new IllegalStateException("Invalid operation for from(): " + opCqlKeyword() + ". Expected SELECT or DELETE");
        }

        if (_hasFromBeenSet) {
            throw new IllegalStateException("from() has already been called for the current query segment");
        }

        // deleteFrom(...) names the table without setting _hasFromBeenSet; a later from(...) would otherwise silently
        // retarget the statement or, once "DELETE FROM t WHERE ..." is rendered, append a second "DELETE ... FROM ...".
        if (_op == OperationType.DELETE && Strings.isNotEmpty(_tableName)) {
            throw new IllegalStateException("The table of this DELETE statement has already been specified by deleteFrom(...)");
        }

        if (_op == OperationType.QUERY && N.isEmpty(_propOrColumnNames) && N.isEmpty(_propOrColumnNameAliases) && N.isEmpty(_multiSelects)) {
            throw new IllegalStateException("Column names must be set by select() before calling from()");
        }
    }

    /**
     * Emits the {@code SELECT} or {@code DELETE} keyword (plus any select modifier) that precedes the FROM clause.
     * Unlike the parent builder, DELETE is accepted because CQL supports {@code DELETE col1, col2 FROM tbl}.
     *
     * @param tableName the single table reference already validated by {@code from(...)}; must not be {@code null}
     * @throws IllegalStateException if this builder is closed, the operation is not SELECT or DELETE, or {@code from(...)} was already called
     *         for the current query segment, or a SELECT has no columns
     * @throws IllegalArgumentException if {@code tableName} is {@code null}
     */
    @Override
    protected void appendOperationBeforeFrom(final String tableName) throws IllegalStateException, IllegalArgumentException {
        assertNotClosed();

        if (_op != OperationType.QUERY && _op != OperationType.DELETE) {
            throw new IllegalStateException("Invalid operation for from(): " + opCqlKeyword() + ". Expected SELECT or DELETE");
        }

        if (_hasFromBeenSet) {
            throw new IllegalStateException("from() has already been called for the current query segment");
        }

        if (_op == OperationType.QUERY && N.isEmpty(_propOrColumnNames) && N.isEmpty(_propOrColumnNameAliases) && N.isEmpty(_multiSelects)) {
            throw new IllegalStateException("No columns selected. Call select() to specify columns before building query");
        }

        N.checkArgNotNull(tableName, cs.tableName);

        // CQL has no table aliases. from(...) validates the complete reference before rendering, so
        // quoted identifiers containing spaces must remain intact rather than being split as aliases.
        _tableName = tableName.trim();
        _tableAlias = null;

        if (_op == OperationType.DELETE) {
            _sb.append(_DELETE);
        } else {
            _sb.append(_SELECT);
            // Mirrors the parent builder: selectModifier()/distinct() called after from() insert the
            // modifier at this buffer position; without it the modifier is silently dropped.
            _selectKeywordEndIdx = _sb.length();
        }

        if (Strings.isNotEmpty(_selectModifier)) {
            _sb.append(_SPACE);
            appendStringExpr(_selectModifier, false);
        }

        if (N.notEmpty(_propOrColumnNames) || N.notEmpty(_propOrColumnNameAliases) || N.notEmpty(_multiSelects)) {
            _sb.append(_SPACE);
        }
    }

    /**
     * Renders {@code cond} using Cassandra CQL relation syntax; relations of a junction are joined without SQL-style
     * parentheses. A multi-column IN renders as {@code (c1, c2) IN ((?, ?), (?, ?))}, which Cassandra accepts for clustering
     * columns in a WHERE clause; one over a single column renders as a plain {@code c1 IN (?, ?)}.
     *
     * @param cond the condition to render; must not be {@code null}
     * @throws IllegalStateException if this builder is closed
     * @throws IllegalArgumentException if {@code cond} is {@code null}; if {@code cond} or a nested condition is not supported by CQL (a binary
     *         operator other than {@code =}, {@code !=}, {@code >}, {@code >=}, {@code <}, {@code <=} or {@code LIKE};
     *         {@code LIKE} in an IF clause; BETWEEN, NOT BETWEEN, NOT IN, a sub-query, HAVING or another clause
     *         condition, including a WHERE clause in an IF clause; a composable predicate such as NOT or EXISTS; an OR
     *         junction; or an unrecognized condition type), compares a column with {@code null} (allowed only with {@code =} or {@code !=} in an IF clause),
     *         has an empty junction or IN list or a {@code null} IN value, is a multi-column IN in an IF clause, references
     *         a sub-entity property itself instead of one of its columns, or references a blank column name or one containing
     *         a CQL comment token, ending inside an unclosed string literal, quoted identifier or {@code $$} string, or
     *         containing a {@code ;} outside quotes and comments
     */
    @Override
    protected void appendCondition(final Condition cond) throws IllegalStateException, IllegalArgumentException {
        assertNotClosed();
        N.checkArgNotNull(cond, cs.cond);

        _conditionDepth++;
        try {
            if (cond instanceof final Binary binary) {
                final String propName = binary.propName();
                final Operator operator = binary.operator();

                if (operator != Operator.EQUAL && operator != Operator.NOT_EQUAL && operator != Operator.GREATER_THAN && operator != Operator.LIKE
                        && operator != Operator.GREATER_THAN_OR_EQUAL && operator != Operator.LESS_THAN && operator != Operator.LESS_THAN_OR_EQUAL) {
                    throw new IllegalArgumentException("Cassandra CQL does not support binary operator: " + operator);
                }

                if (_renderingIfCondition && operator == Operator.LIKE) {
                    throw new IllegalArgumentException("Cassandra CQL lightweight-transaction IF conditions do not support LIKE");
                }

                if (binary.propValue() == null && (!_renderingIfCondition || operator != Operator.EQUAL && operator != Operator.NOT_EQUAL)) {
                    throw new IllegalArgumentException(
                            _renderingIfCondition ? "Cassandra CQL lightweight-transaction IF conditions support null only with = or !=: " + propName
                                    : "Cassandra CQL WHERE relations cannot compare a column to null: " + propName);
                }

                appendColumnName(propName);

                _sb.append(_SPACE);
                _sb.append(binary.operator().toString());
                _sb.append(_SPACE);

                final Object propValue = binary.propValue();
                setParameter(propName, propValue);
            } else if (cond instanceof Between || cond instanceof NotBetween) {
                throw new IllegalArgumentException(
                        "Cassandra CQL does not support BETWEEN or NOT BETWEEN; compose >= and <= relations with Filters.and instead");
            } else if (cond instanceof final In in) {
                // values(), not parameters(): parameters() splices Condition-typed elements into
                // their flattened parameter values, silently changing the placeholder count of the IN list.
                final List<?> params = in.values();

                if (N.isEmpty(params)) {
                    throw new IllegalArgumentException("A Cassandra CQL IN relation requires at least one value");
                }

                for (final Object value : params) {
                    if (value == null) {
                        throw new IllegalArgumentException("A Cassandra CQL IN relation cannot contain null values");
                    }
                }

                if (in.propNames().size() > 1) {
                    appendTupleInRelation(in, params);
                    return;
                }

                // Cassandra limits a tuple relation to clustering columns and rejects it in an IF clause, so a one-column
                // Filters.in(List.of("c"), rows) renders as c IN (...) over the single value of each row.
                final boolean oneValueRows = in.usesRowValueConstructor();
                final String propName = in.propName();
                appendColumnName(propName);

                _sb.append(_SPACE);
                _sb.append(in.operator().toString());
                _sb.append(SK.SPACE_PARENTHESIS_L);

                for (int i = 0, len = params.size(); i < len; i++) {
                    if (i > 0) {
                        _sb.append(SK.COMMA_SPACE);
                    }

                    final Object value = oneValueRows ? ((List<?>) params.get(i)).get(0) : params.get(i);

                    if (_sqlPolicy == SqlPolicy.NAMED_SQL || _sqlPolicy == SqlPolicy.IBATIS_SQL) {
                        setParameter(propName + (i + 1), value);
                    } else {
                        setParameter(propName, value);
                    }
                }

                _sb.append(SK._PARENTHESIS_R);
            } else if (cond instanceof InSubQuery || cond instanceof NotIn || cond instanceof NotInSubQuery || cond instanceof SubQuery) {
                // A bare SubQuery (e.g. the value of Filters.eq("a", subQuery)) has the EMPTY operator, which left the message
                // ending in ": " with nothing after it, and "IN" alone read as if IN itself were unsupported: name the construct.
                final String rejected = cond instanceof SubQuery ? "sub-query"
                        : cond instanceof NotIn ? cond.operator().toString() : cond.operator() + " (sub-query)";

                throw new IllegalArgumentException("Cassandra CQL does not support NOT IN or sub-queries: " + rejected);
            } else if (cond instanceof final Where where) {
                if (_renderingIfCondition) {
                    // WHY: onlyIf(Filters.where(...)) rendered "... IF  WHERE b = ?", which Cassandra rejects ("no viable alternative
                    // at input 'WHERE'"); an IF clause takes relations only (junctions reject a nested Where already).
                    throw new IllegalArgumentException(
                            "A Cassandra CQL lightweight-transaction IF condition cannot be a WHERE clause; pass the relation itself to onlyIf(...), without Filters.where(...)");
                }
                if (_conditionDepth > 1) {
                    // WHY: a Where nested inside Binary, In, Junction, or another Where would emit an inline " WHERE ..."
                    // clause (e.g. "WHERE a =  WHERE b = ?") instead of a relation.
                    throw new IllegalArgumentException(
                            "Nested WHERE clause is not supported in Cassandra CQL; pass the relation itself without Filters.where(...)");
                }

                _sb.append(_SPACE);
                _sb.append(where.operator().toString());
                _sb.append(_SPACE);

                appendCondition(where.condition());
            } else if (cond instanceof Having || cond instanceof Cell) {
                throw new IllegalArgumentException("Cassandra CQL does not support SQL clause condition: " + cond.operator());
            } else if (cond instanceof final ComposableCell cell) {
                // SQL-style unary predicates (Not / Exists / NotExists / Any / All / Some) are not
                // part of Cassandra's WHERE grammar.
                throw new IllegalArgumentException("Cassandra CQL does not support composable predicate: " + cell.operator());
            } else if (cond instanceof final Junction junction) {
                final List<Condition> conditionList = junction.conditions();

                if (N.isEmpty(conditionList)) {
                    throw new IllegalArgumentException("The junction condition(" + junction.operator().toString() + ") doesn't include any element.");
                }

                if (SK.OR.equalsIgnoreCase(junction.operator().toString())) {
                    throw new IllegalArgumentException("OR conditions are not supported by Cassandra CQL WHERE clauses");
                }

                if (conditionList.size() == 1) {
                    appendCondition(conditionList.get(0));
                } else {
                    for (int i = 0, size = conditionList.size(); i < size; i++) {
                        if (i > 0) {
                            _sb.append(_SPACE);
                            _sb.append(junction.operator().toString());
                            _sb.append(_SPACE);
                        }

                        // CQL uses "relation AND relation" in both WHERE and LWT IF clauses; SQL-style
                        // parentheses around each complete relation are not part of that grammar.
                        appendCondition(conditionList.get(i));
                    }

                }
            } else if (cond instanceof SqlExpression) {
                // Identifier tokens in the expression ARE normalized per the naming policy (appendStringExpr);
                // quoted string literals, numbers, and function names are kept as-is.
                appendStringExpr(((SqlExpression) cond).literal(), false);
            } else {
                throw new IllegalArgumentException("Unsupported condition: " + cond.toString());
            }
        } finally {
            _conditionDepth--;
        }
    }

    /**
     * Renders {@code (c1, c2) IN ((?, ?), (?, ?))}.
     *
     * @param in the multi-column condition
     * @param rows {@code in.values()}, which copies rows that hold arrays or dates on each call
     * @throws IllegalArgumentException if an IF clause is being rendered, or a column name or value is rejected
     */
    private void appendTupleInRelation(final In in, final List<?> rows) throws IllegalArgumentException {
        final List<String> propNames = in.propNames();

        if (_renderingIfCondition) {
            throw new IllegalArgumentException("Cassandra CQL lightweight-transaction IF conditions do not support a multi-column IN: " + propNames);
        }

        final boolean named = _sqlPolicy == SqlPolicy.NAMED_SQL || _sqlPolicy == SqlPolicy.IBATIS_SQL;
        String separator = "(";

        for (final String propName : propNames) {
            _sb.append(separator);
            appendColumnName(propName);
            separator = ", ";
        }

        _sb.append(") ").append(in.operator()).append(SK.SPACE_PARENTHESIS_L);

        int rowNumber = 0;

        for (final Object row : rows) {
            _sb.append(rowNumber++ == 0 ? "(" : ", (");

            int column = 0;

            // The condition stores each row as a list holding one non-null value per column.
            for (final Object value : (List<?>) row) {
                if (column > 0) {
                    _sb.append(SK.COMMA_SPACE);
                }

                final String propName = propNames.get(column++);
                setParameter(named ? propName + rowNumber : propName, value);
            }

            _sb.append(SK._PARENTHESIS_R);
        }

        _sb.append(SK._PARENTHESIS_R);
    }

    /**
     * @throws IllegalArgumentException if an alias is null, blank, quoted, contains a line break, or contains a CQL comment token
     */
    private static void validateColumnAliases(final Map<String, String> propOrColumnNameAliases) throws IllegalArgumentException {
        for (final String alias : propOrColumnNameAliases.values()) {
            if (Strings.isBlank(alias) || alias.indexOf('"') >= 0 || alias.indexOf('`') >= 0 || alias.indexOf('\r') >= 0 || alias.indexOf('\n') >= 0
                    || alias.contains("--") || alias.contains("//") || alias.contains("/*") || alias.contains("*/")) {
                throw new IllegalArgumentException("Column alias must not be null, blank, quoted, or contain CQL comment tokens");
            }
        }
    }

    /**
     * Returns {@code true} for an {@code @Entity}-annotated {@link Map} subclass. {@code Beans.isBeanClass} accepts it, but its
     * only bean-like getters are the Map's own ({@code isEmpty()} became an {@code empty} column) plus any key accessors:
     * a Map entity's columns are its entries, as {@code insert(entity)} and the executors treat them, so no class-based
     * path may derive a column list from its getters. A plain Map class is not a bean class and is rejected as before.
     * The executors read rows into such a class keyed by the column names the server returns for {@code SELECT *}
     * ({@code first_name} under {@code SNAKE_CASE}, not the entry key {@code firstName}), without applying {@code @Column}
     * (see the "@Entity Map subclasses" note of {@link CassandraExecutorBase}).
     */
    private static boolean isMapEntityClass(final Class<?> entityClass) {
        return entityClass != null && Map.class.isAssignableFrom(entityClass) && Beans.isBeanClass(entityClass);
    }

    /**
     * @throws IllegalArgumentException if {@code entityClass} is null, is not an entity bean class, is a {@code Map} entity
     *         class, or has no deletable non-key property after exclusions
     */
    private static Collection<String> getDeletePropNamesByClass(final Class<?> entityClass, final Set<String> excludedPropNames)
            throws IllegalArgumentException {
        if (isMapEntityClass(entityClass)) {
            // No column list can be derived (see isMapEntityClass), and an empty one would turn this column delete into a
            // whole-row delete, which the check below rejects for a bean class as well.
            throw new IllegalArgumentException("A Map entity class has no fixed columns to delete: " + entityClass.getName()
                    + "; use deleteFrom(...) to delete entire rows, or delete(columnNames...) for specific columns");
        }

        final Collection<String>[] val = loadPropNamesByClass(entityClass);
        // val[2] (writable props: @ReadOnly/@ReadOnlyId/@Transient removed, no dotted sub-entity props):
        // the documented contract for delete(Class). Id props are removed as well because Cassandra
        // rejects DELETE on primary-key columns.
        final List<String> propNames = new ArrayList<>(val[2]);
        propNames.removeAll(canonicalKeyPropNames(entityClass));

        if (N.notEmpty(excludedPropNames)) {
            // Same membership test as ArrayList.removeAll (the set is asked about each column), but a probe the set rejects
            // with ClassCastException/NullPointerException excludes nothing instead of failing, as on every other path.
            propNames.removeIf(propName -> excludes(excludedPropNames, propName));
        }

        // An empty column list changes DELETE's meaning to deletion of the entire row. A column-delete factory
        // must reject that case; callers who intend to remove rows use deleteFrom(...) explicitly.
        N.checkArgument(N.notEmpty(propNames), "No deletable non-key properties remain after exclusions for: {}", entityClass.getName());

        return propNames;
    }

    /**
     * @throws IllegalArgumentException if {@code entityClass} is null or is not an entity bean class, or is a {@code Map}
     *         entity class and {@code excludedPropNames} is not empty
     */
    private static Collection<String> getUpdatePropNamesByClass(final Class<?> entityClass, final Set<String> excludedPropNames)
            throws IllegalArgumentException {
        if (isMapEntityClass(entityClass)) {
            // No implicit SET list (see isMapEntityClass): update(mapEntityClass) names the table only, and an explicit
            // set(...) supplies the columns, as CassandraExecutorBase.prepareUpdate does with the entity's entries. Without
            // one, build() rejects the statement ("set() must be called ...") as for update(tableName, entityClass).
            // WHY: as select(mapEntityClass, excludedPropNames) does, exclusions are rejected rather than silently ignored:
            // there is no implicit column list for them to narrow.
            if (N.notEmpty(excludedPropNames)) {
                throw new IllegalArgumentException("A Map entity class has no fixed columns to exclude from: " + entityClass.getName()
                        + "; name the columns to update with set(...) instead");
            }

            return new ArrayList<>(0);
        }

        // Id props are removed from the implicit SET list because Cassandra rejects SET on primary-key columns
        // ("PRIMARY KEY part ... found in SET part"); they belong in the WHERE clause, like delete(Class).
        // The caller's set is asked about each name, and a probe it fails excludes nothing (withoutExcluded). The (immutable,
        // possibly cached) list is copied once for removeAll.
        final List<String> propNames = new ArrayList<>(withoutExcluded(QueryUtil.updatePropNames(entityClass, null), excludedPropNames));
        propNames.removeAll(canonicalKeyPropNames(entityClass));

        return propNames;
    }

    /**
     * @return the primary-key property names of {@code entityClass} (including the canonical {@code BeanInfo} property name
     *         of a key registered under another spelling): the keys registered with
     *         {@link CassandraExecutorBase#registerKeys(Class, Collection)}, otherwise its {@code @Id} properties
     * @throws IllegalArgumentException if {@code entityClass} is not an entity bean class
     */
    private static List<String> canonicalKeyPropNames(final Class<?> entityClass) throws IllegalArgumentException {
        // Same key resolution as the executor: QueryUtil.idPropNames alone misses keys declared via registerKeys(...),
        // whose columns Cassandra rejects in SET or a column DELETE just like @Id ones.
        return CassandraExecutorBase.canonicalKeyPropNames(entityClass);
    }

    /**
     * Entry point for building CQL statements with a fixed {@link SqlDialect} (naming policy + parameter style).
     *
     * <p>Share a dialect across threads and create a separate builder for each statement.</p>
     *
     * <p>Each predefined constant on {@code Dsl} (e.g. {@link #PSC}, {@link #NSC},
     * {@link #SCCB}) is a {@code Dsl} bound to a specific dialect. Call one of the statement methods
     * &mdash; {@code insert}, {@code select}, {@code update}, {@code delete}, {@code deleteFrom}, {@code count},
     * etc. &mdash; to obtain a fresh {@link CqlBuilder} configured for that operation. Dsl instances are
     * immutable and thread-safe; the {@link CqlBuilder} instances they produce are not.</p>
     */
    public static final class Dsl {

        /**
         * Raw-CQL DSL with {@code snake_case} naming; values are inlined as CQL literals rather than parameterized.
         *
         * @deprecated {@link #PSC} or {@link #NSC} is preferred for better security and performance.
         *             Un-parameterized CQL is vulnerable to CQL injection attacks.
         */
        @Deprecated
        public static final CqlBuilder.Dsl SCCB = new Dsl(NamingPolicy.SNAKE_CASE, SqlPolicy.RAW_SQL);
        /**
         * Raw-CQL DSL with {@code SCREAMING_SNAKE_CASE} naming; values are inlined as CQL literals rather than parameterized.
         *
         * @deprecated {@link #PAC} or {@link #NAC} is preferred for better security and performance.
         *             Un-parameterized CQL is vulnerable to CQL injection attacks.
         */
        @Deprecated
        public static final CqlBuilder.Dsl ACCB = new Dsl(NamingPolicy.SCREAMING_SNAKE_CASE, SqlPolicy.RAW_SQL);
        /**
         * Raw-CQL DSL with {@code lowerCamelCase} naming; values are inlined as CQL literals rather than parameterized.
         *
         * @deprecated {@link #PLC} or {@link #NLC} is preferred for better security and performance.
         *             Un-parameterized CQL is vulnerable to CQL injection attacks.
         */
        @Deprecated
        public static final CqlBuilder.Dsl LCCB = new Dsl(NamingPolicy.CAMEL_CASE, SqlPolicy.RAW_SQL);
        /**
         * Parameterized-CQL DSL ({@code ?} placeholders) that leaves property/column names unchanged.
         */
        public static final CqlBuilder.Dsl PSB = new Dsl(NamingPolicy.NO_CHANGE, SqlPolicy.PARAMETERIZED_SQL);
        /**
         * Parameterized-CQL DSL ({@code ?} placeholders) with {@code snake_case} naming.
         */
        public static final CqlBuilder.Dsl PSC = new Dsl(NamingPolicy.SNAKE_CASE, SqlPolicy.PARAMETERIZED_SQL);
        /**
         * Parameterized-CQL DSL ({@code ?} placeholders) with {@code SCREAMING_SNAKE_CASE} naming.
         */
        public static final CqlBuilder.Dsl PAC = new Dsl(NamingPolicy.SCREAMING_SNAKE_CASE, SqlPolicy.PARAMETERIZED_SQL);
        /**
         * Parameterized-CQL DSL ({@code ?} placeholders) with {@code lowerCamelCase} naming.
         */
        public static final CqlBuilder.Dsl PLC = new Dsl(NamingPolicy.CAMEL_CASE, SqlPolicy.PARAMETERIZED_SQL);
        /**
         * Named-CQL DSL ({@code :name} placeholders) that leaves property/column names unchanged.
         */
        public static final CqlBuilder.Dsl NSB = new Dsl(NamingPolicy.NO_CHANGE, SqlPolicy.NAMED_SQL);
        /**
         * Named-CQL DSL ({@code :name} placeholders) with {@code snake_case} naming.
         */
        public static final CqlBuilder.Dsl NSC = new Dsl(NamingPolicy.SNAKE_CASE, SqlPolicy.NAMED_SQL);
        /**
         * Named-CQL DSL ({@code :name} placeholders) with {@code SCREAMING_SNAKE_CASE} naming.
         */
        public static final CqlBuilder.Dsl NAC = new Dsl(NamingPolicy.SCREAMING_SNAKE_CASE, SqlPolicy.NAMED_SQL);
        /**
         * Named-CQL DSL ({@code :name} placeholders) with {@code lowerCamelCase} naming.
         */
        public static final CqlBuilder.Dsl NLC = new Dsl(NamingPolicy.CAMEL_CASE, SqlPolicy.NAMED_SQL);

        // Only the predefined instances are cached. Custom dialects may hold application callbacks.
        private static final Map<SqlDialect, Dsl> PREDEFINED = Map.ofEntries(Map.entry(PSB.sqlDialect, PSB), Map.entry(PSC.sqlDialect, PSC),
                Map.entry(PAC.sqlDialect, PAC), Map.entry(PLC.sqlDialect, PLC), Map.entry(NSB.sqlDialect, NSB), Map.entry(NSC.sqlDialect, NSC),
                Map.entry(NAC.sqlDialect, NAC), Map.entry(NLC.sqlDialect, NLC), Map.entry(SCCB.sqlDialect, SCCB), Map.entry(ACCB.sqlDialect, ACCB),
                Map.entry(LCCB.sqlDialect, LCCB));

        /** The dialect (naming policy + parameter style) this DSL is bound to. */
        final SqlDialect sqlDialect;

        /** The naming policy applied to property/column names; never {@code null}. */
        final NamingPolicy namingPolicy;

        /**
         * The dialect this DSL's builders are constructed with, as {@code validateCqlDialect} returned it: {@link #sqlDialect}
         * itself unless its product name is a CQL product's that also contains a relational product's name.
         */
        private final SqlDialect builderDialect;

        private Dsl(final NamingPolicy namingPolicy, final SqlPolicy sqlPolicy) {
            this(SqlDialect.builder().namingPolicy(namingPolicy).sqlPolicy(sqlPolicy).build());
        }

        /**
         * Constructs a {@code Dsl} bound to the given dialect.
         *
         * @param sqlDialect the dialect (naming policy + parameter style) to bind
         * @throws IllegalArgumentException if {@code sqlDialect} is null, specifies backtick identifier quoting, or specifies
         *         a relational (non-CQL) SQL product such as MySQL or PostgreSQL (see {@link #forDialect(SqlDialect)})
         */
        Dsl(final SqlDialect sqlDialect) throws IllegalArgumentException {
            N.checkArgNotNull(sqlDialect, cs.sqlDialect);

            builderDialect = validateCqlDialect(sqlDialect);
            this.sqlDialect = sqlDialect;
            namingPolicy = sqlDialect.namingPolicy() == null ? NamingPolicy.SNAKE_CASE : sqlDialect.namingPolicy();
        }

        /**
         * Creates a {@code Dsl} bound to the given {@link SqlDialect}, fixing the naming policy and
         * parameter style of every {@link CqlBuilder} it produces.
         *
         * <p>The common dialect combinations are already exposed as predefined constants on
         * {@code Dsl} (for example {@link #PSC} or {@link #NSC}); use this
         * factory to obtain a DSL for a combination that is not predefined. The returned {@code Dsl} is
         * immutable and thread-safe, so it is typically stored in a {@code static final} field and reused.</p>
         *
         * <p>There is no {@code NamingPolicy.KEBAB_CASE} dialect to pass: {@code SqlDialect}'s builder rejects that naming
         * policy with an {@code IllegalArgumentException}, because hyphenated names such as {@code first-name} are not valid
         * unquoted CQL identifiers.</p>
         *
         * <p>The dialect's product info only decides whether the dialect is accepted; it never changes the CQL that is
         * built. A product name with a word "cassandra", "scylla", "keyspaces" or "astra" (optionally followed by "db" and
         * digits, ignoring case) is accepted even when it also contains a relational product's name
         * ({@code "ScyllaDB-mysql"}, {@code "AstraDB/H2"}, {@code "Cassandra on SQL Server"}), and the builders of such a
         * {@code Dsl} render the same plain CQL as those of a dialect naming no product (double-quoted aliases,
         * {@code LIMIT n}, {@code true}/{@code false} literals); their {@code sqlDialect()} returns the dialect without its
         * product info.</p>
         *
         * @param sqlDialect the dialect (naming policy + parameter style) the DSL is bound to
         * @return a {@code Dsl} that produces {@link CqlBuilder} instances using the given dialect
         * @throws IllegalArgumentException if {@code sqlDialect} is {@code null}, specifies backtick identifier quoting
         *         (whatever its product name), or specifies a relational (non-CQL) SQL product such as MySQL or PostgreSQL
         *         whose name has no CQL product word as described above; see the {@link CqlBuilder} constructor
         */
        public static Dsl forDialect(final SqlDialect sqlDialect) throws IllegalArgumentException {
            N.checkArgNotNull(sqlDialect, cs.sqlDialect);
            final Dsl predefined = PREDEFINED.get(sqlDialect);
            return predefined != null ? predefined : new Dsl(sqlDialect);
        }

        private CqlBuilder createCqlBuilderInstance() {
            // The dialect was validated once by the Dsl constructor.
            return new CqlBuilder(builderDialect, true);
        }

        /**
         * Runs the remaining set-up of a builder this factory has just created and returns that builder. If the set-up
         * fails, the builder (which the caller never receives and so can never build) is built to release its pooled
         * buffer and active-builder slot before the original failure is rethrown, as the parent {@code SqlBuilder} DSL
         * does; otherwise every rejected factory call would permanently inflate the parent's active-builder count.
         */
        private static CqlBuilder setUpOrRelease(final CqlBuilder instance, final Runnable setUp) {
            try {
                setUp.run();

                return instance;
            } catch (final RuntimeException | Error e) {
                try {
                    instance.build();
                } catch (final RuntimeException | Error cleanupFailure) {
                    // Expected for an incomplete statement (e.g. an INSERT without a table); build() releases the
                    // builder in its finally block regardless, so only the original failure is reported.
                }

                throw e;
            }
        }

        /**
         * Creates an INSERT statement for a single column expression.
         *
         * <p>This method creates an INSERT statement template with a single column. The actual value
         * will be provided as a parameter when executing the query.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.insert("firstName").into("account").build().query();
         * // Output: INSERT INTO account (first_name) VALUES (?)
         * }</pre>
         *
         * @param expr the column name or expression to insert
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if expr is null or empty
         */
        public CqlBuilder insert(final String expr) throws IllegalArgumentException {
            N.checkArgNotEmpty(expr, INSERTION_PART_MSG);

            return insert(N.asArray(expr));
        }

        /**
         * Creates an INSERT statement for multiple columns.
         *
         * <p>This method creates an INSERT statement template with multiple columns. Property names
         * are automatically converted per the DSL's naming policy (snake_case in the PSC examples shown). Values will be provided as parameters
         * when executing the query.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.insert("firstName", "lastName", "email")
         *                 .into("account")
         *                 .build().query();
         * // Output: INSERT INTO account (first_name, last_name, email) VALUES (?, ?, ?)
         * }</pre>
         *
         * @param propOrColumnNames the property or column names to insert
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if propOrColumnNames is null or empty
         */
        public CqlBuilder insert(final String... propOrColumnNames) throws IllegalArgumentException {
            N.checkArgNotEmpty(propOrColumnNames, INSERTION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.ADD;
            // Keep a private array. The statement is rendered later, after the caller may have reused its array.
            instance._propOrColumnNames = Arrays.asList(propOrColumnNames.clone());

            return instance;
        }

        /**
         * Creates an INSERT statement for a collection of columns.
         *
         * <p>This method provides flexibility when column names are dynamically generated or come from
         * a collection. Property names are automatically converted per the DSL's naming policy (snake_case in the PSC examples shown).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> columns = Arrays.asList("firstName", "lastName", "email");
         * String cql = PSC.insert(columns).into("account").build().query();
         * // Output: INSERT INTO account (first_name, last_name, email) VALUES (?, ?, ?)
         * }</pre>
         *
         * @param propOrColumnNames collection of property or column names to insert
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if propOrColumnNames is null or empty
         */
        public CqlBuilder insert(final Collection<String> propOrColumnNames) throws IllegalArgumentException {
            N.checkArgNotEmpty(propOrColumnNames, INSERTION_PART_MSG);

            final List<String> copiedColumns = new ArrayList<>(propOrColumnNames);
            N.checkArgNotEmpty(copiedColumns, INSERTION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.ADD;
            instance._propOrColumnNames = copiedColumns;

            return instance;
        }

        /**
         * Creates an INSERT statement from a map of property names and values.
         *
         * <p>This method generates an INSERT statement where map keys represent property names
         * (converted per the DSL's naming policy) and values are used to generate parameter placeholders.
         * The CQL string and parameter list can both be retrieved from the {@code SP} returned
         * by {@link CqlBuilder#build()}.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, Object> props = new LinkedHashMap<>();
         * props.put("firstName", "John");
         * props.put("lastName", "Doe");
         * SP cqlPair = PSC.insert(props).into("account").build();
         * // cqlPair.query():      INSERT INTO account (first_name, last_name) VALUES (?, ?)
         * // cqlPair.parameters(): ["John", "Doe"]
         * }</pre>
         *
         * @param props map of property names to values
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if props is null or empty, or a key is null, a non-String, or repeated
         */
        public CqlBuilder insert(final Map<String, Object> props) throws IllegalArgumentException {
            N.checkArgNotNull(props, INSERTION_PART_MSG);

            final Map<String, Object> copiedProps = columnSnapshot(props);
            N.checkArgNotEmpty(copiedProps, INSERTION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.ADD;
            instance._props = copiedProps;

            return instance;
        }

        /**
         * Creates an INSERT statement from an entity object.
         *
         * <p>This method inspects the entity object and extracts the properties that are
         * suitable for insertion. Properties marked with @Transient, @ReadOnly, or @ReadOnlyId
         * annotations are automatically excluded, as are properties whose value is {@code null}. Unlike the parent SQL
         * builder, an id property ({@code @Id}, or a property named {@code id}) holding {@code 0} is kept: Cassandra never
         * generates keys, so a zero key is a real value (a {@code null} key is still left out). Property names are converted
         * per the DSL's naming policy (snake_case in the PSC examples shown).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Account account = new Account();
         * account.setFirstName("John");
         * account.setLastName("Doe");
         * account.setEmail("john.doe@example.com");
         *
         * SP cqlPair = PSC.insert(account).into("account").build();
         * // cqlPair.query():      INSERT INTO account (first_name, last_name, email) VALUES (?, ?, ?)
         * // cqlPair.parameters(): ["John", "Doe", "john.doe@example.com"]
         * }</pre>
         *
         * @param entity the entity object to insert
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entity is null; if a String entity is blank; if a Map entity is empty or
         *         has a non-String or blank key; if any other entity is not an instance of an entity bean class; or if an
         *         entity bean has no insertable property with a non-null value (only {@code @ReadOnly}/{@code @Transient}
         *         properties, or every insertable value {@code null})
         */
        public CqlBuilder insert(final Object entity) throws IllegalArgumentException {
            return insert(entity, null);
        }

        /**
         * Creates an INSERT statement from an entity object with excluded properties.
         *
         * <p>This method allows fine-grained control over which properties to include in the INSERT
         * statement. Properties in the exclusion set will not be included even if they have values
         * and are normally insertable. As for {@link #insert(Object)}, a property whose value is {@code null} is left out
         * and an id property holding {@code 0} is kept. For a {@code Map} entity, as for a bean, a key is excluded when
         * {@code excludedPropNames.contains(key)}, so a {@code SortedSet} such as
         * {@code new TreeSet<>(String.CASE_INSENSITIVE_ORDER)} keeps its comparator.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Account account = new Account();
         * account.setFirstName("John");
         * account.setLastName("Doe");
         * account.setEmail("john.doe@example.com");
         * account.setCreatedDate(new Date());
         *
         * Set<String> excluded = N.asSet("createdDate");
         * SP cqlPair = PSC.insert(account, excluded).into("account").build();
         * // cqlPair.query():      INSERT INTO account (first_name, last_name, email) VALUES (?, ?, ?)
         * // cqlPair.parameters(): ["John", "Doe", "john.doe@example.com"]
         * }</pre>
         *
         * @param entity the entity object to insert
         * @param excludedPropNames properties to exclude from the insert
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entity is null; if a String entity is blank; if a Map entity is empty,
         *         has a non-String or blank key, or has no entries left after exclusions are applied; if any other
         *         entity is not an instance of an entity bean class; or if an entity bean has no insertable property with
         *         a non-null value left after exclusions (every property excluded, only {@code @ReadOnly}/{@code @Transient}
         *         properties, or every remaining value {@code null})
         */
        public CqlBuilder insert(final Object entity, final Set<String> excludedPropNames) throws IllegalArgumentException {
            N.checkArgNotNull(entity, INSERTION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            return setUpOrRelease(instance, () -> {
                instance._op = OperationType.ADD;
                instance.setEntityClass(entity.getClass());

                if (entity instanceof final String columnName) {
                    N.checkArgument(!QueryUtil.isBlankOrControlOrSpaceOnly(columnName), "entity must not be null, empty, or blank");
                    instance._propOrColumnNames = Collections.singletonList(columnName);
                } else if (entity instanceof final Map<?, ?> map) {
                    final Map<String, Object> props = insertPropsOf(map, "entity map");

                    if (N.notEmpty(excludedPropNames)) {
                        // WHY: ask the exclusion set about each key, so that its own membership rule applies: a case-insensitive
                        // TreeSet holding "FIRSTNAME" excludes the key firstName, as it excludes the property of a bean. The keys
                        // are validated before, so the set is asked only about non-blank String keys.
                        props.keySet().removeIf(propName -> excludes(excludedPropNames, propName));
                        N.checkArgument(!props.isEmpty(), "entity map must contain at least one non-excluded property");
                    }

                    instance._props = props;
                } else {
                    instance._props = insertPropsOf(entity, excludedPropNames);

                    // An INSERT without columns can never be built, and into(...) would report it as an IllegalStateException
                    // ("Column names must be set by insert() ...") blaming a call the caller made correctly. Rejected here
                    // instead, like an empty Map entity and insert(Class, Set): every property excluded, only
                    // @ReadOnly/@Transient properties, or every insertable value null.
                    if (instance._props.isEmpty()) {
                        throw new IllegalArgumentException(
                                noPropsMessage("No insertable property with a non-null value", entity.getClass(), excludedPropNames));
                    }
                }
            });
        }

        /**
         * Returns {@code "<prefix> for: <class name>"}, with {@code " remains after exclusions"} after the prefix only when
         * exclusions were given (an entity class with only {@code @ReadOnly}/{@code @Transient} properties has none to exclude).
         */
        private static String noPropsMessage(final String prefix, final Class<?> entityClass, final Set<String> excludedPropNames) {
            return prefix + (N.isEmpty(excludedPropNames) ? "" : " remains after exclusions") + " for: " + entityClass.getName();
        }

        /**
         * Returns a mutable copy of the entries of an INSERT map, in encounter order.
         *
         * @param map the column names and values
         * @param argName the name of the map in an exception message
         * @throws IllegalArgumentException if {@code map} is empty or has a non-String, blank or duplicate key
         */
        private static Map<String, Object> insertPropsOf(final Map<?, ?> map, final String argName) throws IllegalArgumentException {
            final Map<String, Object> props = columnSnapshot(map);
            N.checkArgument(!props.isEmpty(), argName + " must not be empty");

            for (final String propName : props.keySet()) {
                if (QueryUtil.isBlankOrControlOrSpaceOnly(propName)) {
                    throw new IllegalArgumentException("Key in " + argName + " must not be null, empty, or blank");
                }
            }

            return props;
        }

        /**
         * Returns the insertable property values of entity bean {@code entity} that are not {@code null}, in insert-column
         * order: the parent builder's insert properties minus {@code excludedPropNames}, with id properties kept whatever
         * their value (only a {@code null} value is left out, as for every property).
         *
         * @param entity the entity bean
         * @param excludedPropNames properties to exclude (may be {@code null})
         * @return a new mutable map of property name to value
         * @throws IllegalArgumentException if {@code entity} is not an instance of an entity bean class
         */
        private static Map<String, Object> insertPropsOf(final Object entity, final Set<String> excludedPropNames) throws IllegalArgumentException {
            final BeanInfo beanInfo = ParserUtil.getBeanInfo(entity.getClass());
            // WHY: the parent's INSERT of a bean (and QueryUtil.insertPropNames(entity, ...)) apply the SQL generated-key
            // convention and leave the id properties (@Id, or a property named "id") out when every one of them is null or
            // numerically zero. Cassandra never generates keys and rejects such an INSERT ("Some partition key parts are
            // missing"), so an entity whose key is a legitimate 0 could not be inserted. Only null values are left out here;
            // every other column, and the column order, is the parent's (QueryUtil.insertPropNames(Class, ...) is the same
            // property list with the id properties always included).
            final Collection<String> propNames = withoutExcluded(QueryUtil.insertPropNames(entity.getClass(), null), excludedPropNames);
            final Map<String, Object> props = N.newLinkedHashMap(propNames.size());

            for (final String propName : propNames) {
                final Object propValue = beanInfo.getPropValue(entity, propName);

                if (propValue != null) {
                    props.put(propName, propValue);
                }
            }

            return props;
        }

        /**
         * Converts the rows of a {@code batchInsert(...)} call as the parent builder does, except that a column of entity bean
         * rows is dropped only when it is {@code null} in every row (an id column holding {@code 0} is kept, see
         * {@link #insertPropsOf(Object, Set)}).
         *
         * @param propsList the rows; not null
         * @param first the first non-null row, if present
         * @return the property maps, one per non-null row, all with the same keys
         * @throws IllegalArgumentException if there is no non-null row, rows are mixed or inconsistent, a row is neither a Map nor
         *         an entity bean, a map row has an invalid key, or no column is left after removing the all-null ones
         */
        private static List<Map<String, Object>> toCqlInsertPropsList(final List<?> propsList, final Optional<?> first) throws IllegalArgumentException {
            N.checkArgument(first.isPresent(), "All elements in propsList are null");

            if (first.get() instanceof Map) {
                return toInsertMapRows(propsList);
            }

            // WHY: the parent's batch INSERT also drops the id columns when every row holds a null or zero key (the SQL
            // generated-key convention; see insertPropsOf), which Cassandra rejects for a real key of 0. The bean path below is
            // the parent's with that removal left out; its validation and messages are kept.
            final Class<?> entityClass = first.get().getClass();
            final Collection<String> propNames = QueryUtil.insertPropNames(entityClass, null);
            final BeanInfo beanInfo = ParserUtil.getBeanInfo(entityClass);
            final List<Map<String, Object>> rows = new ArrayList<>(propsList.size());

            for (final Object entity : propsList) {
                if (entity == null) {
                    continue;
                }

                if (entity.getClass() != entityClass) {
                    throw new IllegalArgumentException("All non-null bean entities in propsList must have the same runtime class. Expected: "
                            + entityClass.getName() + ", current: " + entity.getClass().getName());
                }

                final Map<String, Object> props = N.newLinkedHashMap(propNames.size());

                for (final String propName : propNames) {
                    props.put(propName, beanInfo.getPropValue(entity, propName));
                }

                rows.add(props);
            }

            for (final String propName : propNames) {
                boolean allNull = true;

                for (final Map<String, Object> props : rows) {
                    if (props.get(propName) != null) {
                        allNull = false;
                        break;
                    }
                }

                if (allNull) {
                    for (final Map<String, Object> props : rows) {
                        props.remove(propName);
                    }
                }
            }

            N.checkArgument(!rows.get(0).isEmpty(), "No insertable values remain after removing columns that are null in every batch row");

            return rows;
        }

        /** Copies the non-null map rows of a batch, which must all have the key set of the first one. */
        private static List<Map<String, Object>> toInsertMapRows(final List<?> propsList) throws IllegalArgumentException {
            final List<Map<String, Object>> rows = new ArrayList<>(propsList.size());

            for (final Object row : propsList) {
                if (row == null) {
                    continue;
                }

                if (!(row instanceof final Map<?, ?> map)) {
                    throw new IllegalArgumentException("All elements in propsList must be Map when the first non-null element is Map");
                }

                final Map<String, Object> props = insertPropsOf(map, "map row in propsList");

                if (!rows.isEmpty() && !props.keySet().equals(rows.getFirst().keySet())) {
                    throw new IllegalArgumentException("All non-null Maps in propsList must have the same key set for batch INSERT. Expected: "
                            + rows.getFirst().keySet() + ", current: " + props.keySet());
                }

                rows.add(props);
            }

            return rows;
        }

        /**
         * Creates an INSERT statement for an entity class.
         *
         * <p>This method generates an INSERT statement template based on the entity class structure.
         * All properties suitable for insertion (excluding those marked with @Transient, @ReadOnly,
         * or @ReadOnlyId) are included. Property names are converted per the DSL's naming policy (snake_case in the PSC examples shown).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.insert(Account.class).into("account").build().query();
         * // Output: INSERT INTO account (id, first_name, last_name, email, created_date) VALUES (?, ?, ?, ?, ?)
         * }</pre>
         *
         * @param entityClass the entity class
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, is not an entity bean class, is a {@code Map} entity class
         *         (its columns are its entries: use {@link #insert(Object)}), or has no insertable property
         */
        public CqlBuilder insert(final Class<?> entityClass) throws IllegalArgumentException {
            return insert(entityClass, null);
        }

        /**
         * Creates an INSERT statement for an entity class with excluded properties.
         *
         * <p>This method generates an INSERT statement template based on the entity class structure,
         * excluding specified properties. This is useful for creating reusable INSERT templates
         * that omit application-managed fields. Cassandra does not generate missing primary-key values.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Set<String> excluded = N.asSet("createdDate", "modifiedDate");
         * String cql = PSC.insert(Account.class, excluded).into("account").build().query();
         * // Output: INSERT INTO account (id, first_name, last_name, email) VALUES (?, ?, ?, ?)
         * }</pre>
         *
         * @param entityClass the entity class
         * @param excludedPropNames properties to exclude from the insert
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, is not an entity bean class, is a {@code Map} entity class
         *         (its columns are its entries: use {@link #insert(Object, Set)}), or if no insertable property remains
         *         after exclusions
         */
        public CqlBuilder insert(final Class<?> entityClass, final Set<String> excludedPropNames) throws IllegalArgumentException {
            N.checkArgNotNull(entityClass, INSERTION_PART_MSG);

            // WHY: Beans.isBeanClass accepts an @Entity-annotated Map subclass, whose only "property" is the isEmpty() getter,
            // so this rendered "INSERT INTO t (empty) VALUES (?)". A Map entity's columns are its entries (as insert(entity)
            // and the executors treat it), which a class does not have: reject it, as a plain Map class already is.
            if (isMapEntityClass(entityClass)) {
                throw new IllegalArgumentException(
                        "A Map entity class has no fixed columns to insert: " + entityClass.getName() + "; pass a Map instance to insert(Object) instead");
            }

            final CqlBuilder instance = createCqlBuilderInstance();

            return setUpOrRelease(instance, () -> {
                instance._op = OperationType.ADD;
                instance.setEntityClass(entityClass);
                instance._propOrColumnNames = withoutExcluded(QueryUtil.insertPropNames(entityClass, null), excludedPropNames);

                // Rejected here, as insertInto(...) does, rather than by the later into(...), whose IllegalStateException
                // ("Column names must be set by insert() ...") blames a call the caller made correctly.
                if (N.isEmpty(instance._propOrColumnNames)) {
                    throw new IllegalArgumentException(noPropsMessage("No insertable property", entityClass, excludedPropNames));
                }
            });
        }

        /**
         * Creates an INSERT INTO statement for an entity class.
         *
         * <p>This is a convenience method that combines insert() and into() operations.
         * The table name is automatically derived from the entity class name or @Table annotation.
         * Property names are converted per the DSL's naming policy (snake_case in the PSC examples shown).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.insertInto(Account.class).build().query();
         * // Output: INSERT INTO account (id, first_name, last_name, email, created_date) VALUES (?, ?, ?, ?, ?)
         * }</pre>
         *
         * @param entityClass the entity class
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, is not an entity bean class, is a {@code Map} entity class,
         *         has no insertable property, or its derived table name is not exactly one CQL table reference
         */
        public CqlBuilder insertInto(final Class<?> entityClass) throws IllegalArgumentException {
            return insertInto(entityClass, null);
        }

        /**
         * Creates an INSERT INTO statement for an entity class with excluded properties.
         *
         * <p>This convenience method combines insert() and into() operations while allowing
         * property exclusion. The table name is derived from the entity class.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Set<String> excluded = N.asSet("id", "createdDate");
         * String cql = PSC.insertInto(Account.class, excluded).build().query();
         * // Output: INSERT INTO account (first_name, last_name, email) VALUES (?, ?, ?)
         * }</pre>
         *
         * @param entityClass the entity class
         * @param excludedPropNames properties to exclude from the insert
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, is not an entity bean class, is a {@code Map} entity class,
         *         if no insertable property remains after exclusions, or if its derived table name is not exactly one CQL
         *         table reference
         */
        public CqlBuilder insertInto(final Class<?> entityClass, final Set<String> excludedPropNames) throws IllegalArgumentException {
            // insert(...) already rejects an entity class with no insertable property left after the exclusions.
            final CqlBuilder instance = insert(entityClass, excludedPropNames);

            return setUpOrRelease(instance, () -> instance.into(entityClass));
        }

        /**
         * Generates a Cassandra batch containing one INSERT statement per supplied row.
         *
         * <p>The generated CQL uses Cassandra's {@code BEGIN BATCH ... APPLY BATCH} syntax. Every row must expose
         * the same non-empty set of property names; otherwise the generated statements would silently omit values
         * or bind them to the wrong columns. For entity bean rows, a column that is {@code null} in every row is left out;
         * unlike the parent SQL builder, an id column ({@code @Id}, or a property named {@code id}) holding {@code 0} is kept,
         * because Cassandra never generates keys.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<Account> accounts = Arrays.asList(
         *     new Account("John", "Doe"),
         *     new Account("Jane", "Smith"),
         *     new Account("Bob", "Johnson")
         * );
         *
         * SP cqlPair = PSC.batchInsert(accounts).into("account").build();
         * // cqlPair.query():      BEGIN BATCH INSERT INTO account (first_name, last_name) VALUES (?, ?);
         * //                       INSERT INTO account (first_name, last_name) VALUES (?, ?);
         * //                       INSERT INTO account (first_name, last_name) VALUES (?, ?); APPLY BATCH
         * // cqlPair.parameters(): ["John", "Doe", "Jane", "Smith", "Bob", "Johnson"]
         * }</pre>
         *
         * @param propsList collection of entities or property maps to insert
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if {@code propsList} is null or empty or every element is null; if a map
         *         row is empty, has a non-String or blank key, or exposes a different set of property names than the
         *         other map rows; if rows mix maps and beans, bean rows have different runtime classes, or the first
         *         non-null row is neither a Map nor an entity bean; or if no bean column remains after the columns that
         *         are null in every row are removed (all validated eagerly from the supplied rows)
         */
        @Beta
        public CqlBuilder batchInsert(final Collection<?> propsList) throws IllegalArgumentException {
            N.checkArgNotEmpty(propsList, INSERTION_PART_MSG);
            // The rows are read twice below, and a live or single-pass collection can supply other elements the second time.
            final List<?> rows = new ArrayList<>(propsList);

            final CqlBuilder instance = createCqlBuilderInstance();

            return setUpOrRelease(instance, () -> {
                instance._op = OperationType.ADD;
                final Optional<?> first = N.firstNonNull(rows);

                if (first.isPresent() && Beans.isBeanClass(first.get().getClass())) {
                    instance.setEntityClass(first.get().getClass());
                }

                instance._propsList = toCqlInsertPropsList(rows, first);
            });
        }

        /**
         * Creates an UPDATE statement for a table.
         *
         * <p>This method starts building an UPDATE statement. Use the {@code set()} method to specify
         * which columns to update and their values. Property names in subsequent operations will be
         * converted per the DSL's naming policy (snake_case in the PSC examples shown).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.update("account")
         *                 .set("firstName")
         *                 .set("lastName")
         *                 .where(Filters.eq("id", 1))
         *                 .build().query();
         * // Output: UPDATE account SET first_name = ?, last_name = ? WHERE id = ?
         * }</pre>
         *
         * @param tableName the name of the table to update
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if {@code tableName} is not exactly one CQL table reference
         */
        public CqlBuilder update(final String tableName) throws IllegalArgumentException {
            N.checkArgNotEmpty(tableName, UPDATE_PART_MSG);
            checkCqlTableReference(tableName, cs.tableName);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.UPDATE;
            instance._tableName = quoteReservedKeywordsInTableReference(tableName); // a reserved keyword is a syntax error unquoted

            return instance;
        }

        /**
         * Creates an UPDATE statement for a table with entity class mapping.
         *
         * <p>This method creates an UPDATE statement where the entity class provides property-to-column
         * name mapping information. This ensures property names are converted to column names per the
         * DSL's naming policy (snake_case in the PSC examples shown).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.update("account", Account.class)
         *                 .set("firstName")
         *                 .set("lastModified")
         *                 .where(Filters.eq("id", 1))
         *                 .build().query();
         * // Output: UPDATE account SET first_name = ?, last_modified = ? WHERE id = ?
         * }</pre>
         *
         * <p>No implicit SET list is derived here, so with a bean class {@code set(...)} must come before
         * {@code usingTTL(...)}/{@code usingTimestamp(...)}: a USING option called first throws
         * {@code IllegalStateException}, as for {@link #update(String)}. An {@code @Entity}-annotated {@code Map} subclass
         * instead keeps the SET list pending, as {@link #update(Class)} does, so {@code update(table, MapEntity.class)
         * .usingTTL(10).set("a")} renders {@code UPDATE table USING TTL 10 SET a = ?}; {@code set(...)} is still required.</p>
         *
         * @param tableName the name of the table to update
         * @param entityClass the entity class for property mapping. A non-bean class uses the DSL's naming policy alone
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if {@code tableName} is not exactly one CQL table reference, or {@code entityClass} is null
         */
        public CqlBuilder update(final String tableName, final Class<?> entityClass) throws IllegalArgumentException {
            N.checkArgNotEmpty(tableName, UPDATE_PART_MSG);
            checkCqlTableReference(tableName, cs.tableName);
            N.checkArgNotNull(entityClass, UPDATE_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            return setUpOrRelease(instance, () -> {
                instance._op = OperationType.UPDATE;
                instance._tableName = quoteReservedKeywordsInTableReference(tableName); // a reserved keyword is a syntax error unquoted
                instance.setEntityClass(entityClass);
            });
        }

        /**
         * Creates an UPDATE statement for an entity class.
         *
         * <p>This method creates an UPDATE statement where the table name is derived from the entity
         * class name or {@code @Table} annotation. All updatable properties (excluding those marked with
         * {@code @ReadOnly} or {@code @NonUpdatable}, and the primary-key properties, which Cassandra does not
         * allow in a SET clause) are included by default.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.update(Account.class)
         *                 .set("status")
         *                 .where(Filters.eq("id", 1))
         *                 .build().query();
         * // Output: UPDATE account SET status = ? WHERE id = ?
         * }</pre>
         *
         * <p>An {@code @Entity}-annotated {@code Map} subclass has no fixed columns, so it names the table only: there is no
         * implicit SET list, and an explicit {@code set(...)} is required (a USING option may precede it); without one,
         * {@code where(...)} or {@code build()} throws {@code IllegalStateException} ("set() must be called ...").</p>
         *
         * @param entityClass the entity class
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null or is not an entity bean class, or if its table name
         *         is not exactly one CQL table reference
         */
        public CqlBuilder update(final Class<?> entityClass) throws IllegalArgumentException {
            return update(entityClass, null);
        }

        /**
         * Creates an UPDATE statement for an entity class with excluded properties.
         *
         * <p>This method creates an UPDATE statement excluding specified properties in addition to
         * those automatically excluded by annotations (@ReadOnly, @NonUpdatable) and the primary-key
         * properties (via {@code @Id} / registered keys), because Cassandra rejects SET on partition/clustering
         * key columns. This is useful for partial updates or when certain fields should never be updated.
         * The exclusions shape the implicit SET list only; an explicit {@code set(...)} call replaces that list.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Set<String> excluded = N.asSet("createdDate");
         * String cql = PSC.update(Account.class, excluded)
         *                 .where(Filters.eq("id", 1))
         *                 .build().query();
         * // Output: UPDATE account SET first_name = ?, last_name = ?, email = ? WHERE id = ?
         * }</pre>
         *
         * <p>An {@code @Entity}-annotated {@code Map} subclass has no fixed columns, so it names the table only and an explicit
         * {@code set(...)} is required (a USING option may precede it); it accepts no exclusions, as in
         * {@link #select(Class, Set)}.</p>
         *
         * @param entityClass the entity class
         * @param excludedPropNames properties to exclude from the update
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null or is not an entity bean class, if its table name
         *         is not exactly one CQL table reference, or if entityClass is a {@code Map} entity class and
         *         excludedPropNames is not empty
         */
        public CqlBuilder update(final Class<?> entityClass, final Set<String> excludedPropNames) throws IllegalArgumentException {
            N.checkArgNotNull(entityClass, UPDATE_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            return setUpOrRelease(instance, () -> {
                instance._op = OperationType.UPDATE;
                instance.setEntityClass(entityClass);
                instance._tableName = getTableName(entityClass, instance._namingPolicy);
                // Match into(Class)/from(Class): reject an unrenderable @Table name up front
                // instead of silently producing invalid CQL.
                checkCqlTableReference(instance._tableName, cs.tableName);
                instance._tableName = quoteReservedKeywordsInTableReference(instance._tableName); // as into(Class)/from(Class)
                instance._propOrColumnNames = getUpdatePropNamesByClass(entityClass, excludedPropNames);
            });
        }

        /**
         * Creates a DELETE CQL builder for a single column or expression.
         *
         * <p>This method initializes a DELETE statement for one column. The column name is converted
         * per the DSL's naming policy (snake_case in the PSC examples shown). This is useful for deleting
         * specific columns from a row rather than the entire row.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.delete("firstName")
         *                  .from("account")
         *                  .where(Filters.eq("id", 1))
         *                  .build().query();
         * // Output: DELETE first_name FROM account WHERE id = ?
         * }</pre>
         *
         * @param expr the column name or expression to delete
         * @return a new CqlBuilder instance configured for DELETE operation
         * @throws IllegalArgumentException if expr is null or empty
         */
        public CqlBuilder delete(final String expr) throws IllegalArgumentException {
            N.checkArgNotEmpty(expr, DELETION_PART_MSG);

            return delete(N.asArray(expr));
        }

        /**
         * Creates a DELETE CQL builder for multiple columns.
         *
         * <p>This method initializes a DELETE statement for multiple columns. All column names are
         * converted per the DSL's naming policy (snake_case in the PSC examples shown). This allows selective
         * deletion of specific columns from rows.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.delete("firstName", "lastName", "email")
         *                  .from("account")
         *                  .where(Filters.eq("id", 1))
         *                  .build().query();
         * // Output: DELETE first_name, last_name, email FROM account WHERE id = ?
         * }</pre>
         *
         * @param columnNames the column names to delete
         * @return a new CqlBuilder instance configured for DELETE operation
         * @throws IllegalArgumentException if columnNames is null or empty
         */
        public CqlBuilder delete(final String... columnNames) throws IllegalArgumentException {
            N.checkArgNotEmpty(columnNames, DELETION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.DELETE;
            instance._propOrColumnNames = Arrays.asList(columnNames.clone());

            return instance;
        }

        /**
         * Creates a DELETE CQL builder for a collection of columns.
         *
         * <p>This method is useful when column names are determined dynamically. The collection
         * can contain property names that are converted to column names per the DSL's naming policy
         * (snake_case in the PSC examples shown).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> columns = Arrays.asList("firstName", "lastName", "email");
         * String cql = PSC.delete(columns)
         *                  .from("account")
         *                  .where(Filters.eq("id", 1))
         *                  .build().query();
         * // Output: DELETE first_name, last_name, email FROM account WHERE id = ?
         * }</pre>
         *
         * @param columnNames the collection of column names to delete
         * @return a new CqlBuilder instance configured for DELETE operation
         * @throws IllegalArgumentException if columnNames is null or empty
         */
        public CqlBuilder delete(final Collection<String> columnNames) throws IllegalArgumentException {
            N.checkArgNotEmpty(columnNames, DELETION_PART_MSG);

            final List<String> copiedColumns = new ArrayList<>(columnNames);
            N.checkArgNotEmpty(copiedColumns, DELETION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.DELETE;
            instance._propOrColumnNames = copiedColumns;

            return instance;
        }

        /**
         * Creates a DELETE CQL builder for an entity class.
         *
         * <p>This method generates a DELETE statement for all deletable properties of the class.
         * Properties marked with @ReadOnly, @ReadOnlyId, or @Transient are automatically excluded.
         * Primary-key properties (via {@code @Id} / registered keys) are also excluded, because
         * Cassandra rejects DELETE of partition/clustering key columns.
         * This is useful for creating templates for partial row deletion. If no deletable non-key property remains,
         * this method rejects the request; use {@link #deleteFrom(Class)} to delete entire rows.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.delete(Account.class)
         *                  .from("account")
         *                  .where(Filters.eq("id", 1))
         *                  .build().query();
         * // Output: DELETE first_name, last_name, email, created_date FROM account WHERE id = ?
         * }</pre>
         *
         * @param entityClass the entity class
         * @return a new CqlBuilder instance configured for DELETE operation
         * @throws IllegalArgumentException if entityClass is null, is not an entity bean class, or has no deletable
         *         non-key property, or is a {@code Map} entity class (it has no fixed columns: use {@code deleteFrom(...)} to delete entire rows)
         */
        public CqlBuilder delete(final Class<?> entityClass) throws IllegalArgumentException {
            return delete(entityClass, null);
        }

        /**
         * Creates a DELETE CQL builder for an entity class, excluding specified properties.
         *
         * <p>This method generates a DELETE statement excluding annotation-based exclusions
         * ({@code @ReadOnly}, {@code @ReadOnlyId}, {@code @Transient}), primary-key properties
         * (Cassandra rejects DELETE of key columns), and the specified extra properties. Useful for
         * selective column deletion where certain fields should be preserved. If no deletable non-key property
         * remains, this method rejects the request; use {@link #deleteFrom(Class)} to delete entire rows.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Set<String> excluded = N.asSet("email", "createdDate");
         * String cql = PSC.delete(Account.class, excluded)
         *                  .from("account")
         *                  .where(Filters.eq("id", 1))
         *                  .build().query();
         * // Output: DELETE first_name, last_name FROM account WHERE id = ?
         * }</pre>
         *
         * @param entityClass the entity class
         * @param excludedPropNames properties to exclude from the delete
         * @return a new CqlBuilder instance configured for DELETE operation
         * @throws IllegalArgumentException if entityClass is null, is not an entity bean class, or has no deletable
         *         non-key property after exclusions, or is a {@code Map} entity class (it has no fixed columns: use {@code deleteFrom(...)} to delete entire rows)
         */
        public CqlBuilder delete(final Class<?> entityClass, final Set<String> excludedPropNames) throws IllegalArgumentException {
            N.checkArgNotNull(entityClass, DELETION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            return setUpOrRelease(instance, () -> {
                instance._op = OperationType.DELETE;
                instance.setEntityClass(entityClass);
                instance._propOrColumnNames = getDeletePropNamesByClass(entityClass, excludedPropNames);
            });
        }

        /**
         * Creates a DELETE FROM statement for a table.
         *
         * <p>This method starts building a DELETE statement. Typically followed by WHERE conditions
         * to specify which rows to delete. Property names in WHERE conditions are converted per the
         * DSL's naming policy (snake_case in the PSC examples shown).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.deleteFrom("account")
         *                 .where(Filters.eq("status", "inactive"))
         *                 .build().query();
         * // Output: DELETE FROM account WHERE status = ?
         * }</pre>
         *
         * @param tableName the name of the table to delete from
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if {@code tableName} is not exactly one CQL table reference
         */
        public CqlBuilder deleteFrom(final String tableName) throws IllegalArgumentException {
            N.checkArgNotEmpty(tableName, DELETION_PART_MSG);
            checkCqlTableReference(tableName, cs.tableName);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.DELETE;
            instance._tableName = quoteReservedKeywordsInTableReference(tableName); // a reserved keyword is a syntax error unquoted

            return instance;
        }

        /**
         * Creates a DELETE FROM statement for a table with entity class mapping.
         *
         * <p>This method creates a DELETE statement where the entity class provides property-to-column
         * name mapping for WHERE conditions. This ensures property names in conditions are converted
         * per the DSL's naming policy (snake_case in the PSC examples shown).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.deleteFrom("account", Account.class)
         *                 .where(Filters.lt("lastLoginDate", thirtyDaysAgo))
         *                 .build().query();
         * // Output: DELETE FROM account WHERE last_login_date < ?
         * }</pre>
         *
         * @param tableName the name of the table to delete from
         * @param entityClass the entity class for property mapping
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if {@code tableName} is not exactly one CQL table reference, or {@code entityClass} is null
         */
        public CqlBuilder deleteFrom(final String tableName, final Class<?> entityClass) throws IllegalArgumentException {
            N.checkArgNotEmpty(tableName, DELETION_PART_MSG);
            checkCqlTableReference(tableName, cs.tableName);
            N.checkArgNotNull(entityClass, DELETION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            return setUpOrRelease(instance, () -> {
                instance._op = OperationType.DELETE;
                instance._tableName = quoteReservedKeywordsInTableReference(tableName); // a reserved keyword is a syntax error unquoted
                instance.setEntityClass(entityClass);
            });
        }

        /**
         * Creates a DELETE FROM statement for an entity class.
         *
         * <p>This method creates a DELETE statement where the table name is derived from the entity
         * class name or @Table annotation. Property names in WHERE conditions will be automatically
         * converted per the DSL's naming policy (snake_case in the PSC examples shown).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.deleteFrom(Account.class)
         *                 .where(Filters.eq("id", 1))
         *                 .build().query();
         * // Output: DELETE FROM account WHERE id = ?
         * }</pre>
         *
         * @param entityClass the entity class
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null or is not an entity bean class, or if its table name
         *         is not exactly one CQL table reference
         */
        public CqlBuilder deleteFrom(final Class<?> entityClass) throws IllegalArgumentException {
            N.checkArgNotNull(entityClass, DELETION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            return setUpOrRelease(instance, () -> {
                instance._op = OperationType.DELETE;
                instance.setEntityClass(entityClass);
                instance._tableName = getTableName(entityClass, instance._namingPolicy);
                // Match into(Class)/from(Class): reject an unrenderable @Table name up front
                // instead of silently producing invalid CQL.
                checkCqlTableReference(instance._tableName, cs.tableName);
                instance._tableName = quoteReservedKeywordsInTableReference(instance._tableName); // as into(Class)/from(Class)
            });
        }

        /**
         * Creates a SELECT statement with a single expression.
         *
         * <p>This method is useful for complex select expressions, aggregate functions, or when
         * selecting computed values. Property-name tokens inside the expression are converted per the
         * builder's naming policy; function names, quoted literals, and the {@code AS} alias are kept
         * as-is.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.select("COUNT(*)")
         *                 .from("account")
         *                 .where(Filters.eq("status", "active"))
         *                 .build().query();
         * // Output: SELECT COUNT(*) FROM account WHERE status = ?
         *
         * String cql2 = PSC.select("WRITETIME(lastUpdateTime) AS lastUpdatedAt")
         *                  .from("account")
         *                  .build().query();
         * // Output: SELECT WRITETIME(last_update_time) AS lastUpdatedAt FROM account
         * }</pre>
         *
         * @param selectPart the select expression
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if selectPart is null or empty
         */
        public CqlBuilder select(final String selectPart) throws IllegalArgumentException {
            N.checkArgNotEmpty(selectPart, SELECTION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.QUERY;
            instance._propOrColumnNames = Array.asList(selectPart);
            return instance;
        }

        /**
         * Creates a SELECT statement with multiple columns.
         *
         * <p>This method creates a SELECT statement for multiple columns. Property names are
         * converted per the DSL's naming policy (snake_case in the PSC examples shown) and aliased back to their original camelCase names
         * to maintain proper object mapping.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.select("id", "firstName", "lastName", "email")
         *                 .from("account")
         *                 .where(Filters.eq("status", "active"))
         *                 .build().query();
         * // Output: SELECT id, first_name AS "firstName", last_name AS "lastName", email FROM account WHERE status = ?
         * }</pre>
         *
         * @param propOrColumnNames the property or column names to select
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if propOrColumnNames is null or empty
         */
        public CqlBuilder select(final String... propOrColumnNames) throws IllegalArgumentException {
            N.checkArgNotEmpty(propOrColumnNames, SELECTION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.QUERY;
            instance._propOrColumnNames = Arrays.asList(propOrColumnNames.clone());

            return instance;
        }

        /**
         * Creates a SELECT statement with a collection of columns.
         *
         * <p>This method provides flexibility when column names are dynamically generated. Property
         * names are converted per the DSL's naming policy (snake_case in the PSC examples shown) with appropriate aliases.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<String> columns = Arrays.asList("id", "firstName", "lastName");
         * String cql = PSC.select(columns)
         *                 .from("account")
         *                 .build().query();
         * // Output: SELECT id, first_name AS "firstName", last_name AS "lastName" FROM account
         * }</pre>
         *
         * @param propOrColumnNames collection of property or column names to select
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if propOrColumnNames is null or empty
         */
        public CqlBuilder select(final Collection<String> propOrColumnNames) throws IllegalArgumentException {
            N.checkArgNotEmpty(propOrColumnNames, SELECTION_PART_MSG);

            final List<String> copiedColumns = new ArrayList<>(propOrColumnNames);
            N.checkArgNotEmpty(copiedColumns, SELECTION_PART_MSG);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.QUERY;
            instance._propOrColumnNames = copiedColumns;

            return instance;
        }

        /**
         * Creates a SELECT statement with column aliases.
         *
         * <p>This method allows specifying custom aliases for selected columns. The map keys are
         * property names (converted per the DSL's naming policy) and values are their desired aliases in the
         * result set.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<String, String> columnAliases = new LinkedHashMap<>();
         * columnAliases.put("firstName", "fname");
         * columnAliases.put("lastName", "lname");
         * columnAliases.put("emailAddress", "email");
         *
         * String cql = PSC.select(columnAliases)
         *                 .from("account")
         *                 .build().query();
         * // Output: SELECT first_name AS "fname", last_name AS "lname", email_address AS "email" FROM account
         * }</pre>
         *
         * @param propOrColumnNameAliases map of property/column names to their aliases
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if propOrColumnNameAliases is null or empty, a key is null, a non-String,
         *         or repeated, or an alias is null or blank, or contains a double quote, a backtick, a line break or a CQL
         *         comment token
         */
        public CqlBuilder select(final Map<String, String> propOrColumnNameAliases) throws IllegalArgumentException {
            N.checkArgNotNull(propOrColumnNameAliases, SELECTION_PART_MSG);

            final Map<String, String> copiedAliases = columnSnapshot(propOrColumnNameAliases);
            N.checkArgNotEmpty(copiedAliases, SELECTION_PART_MSG);
            validateColumnAliases(copiedAliases);

            final CqlBuilder instance = createCqlBuilderInstance();

            instance._op = OperationType.QUERY;
            instance._propOrColumnNameAliases = copiedAliases;

            return instance;
        }

        /**
         * Creates a SELECT statement for all properties of an entity class.
         *
         * <p>This method generates a SELECT statement including all properties from the entity class
         * that are not marked with @Transient. Property names are converted per the DSL's naming policy with
         * appropriate aliases.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.select(Account.class)
         *                 .from("account")
         *                 .build().query();
         * // Output: SELECT id AS "id", first_name AS "firstName", last_name AS "lastName", email AS "email", created_date AS "createdDate" FROM account
         * }</pre>
         *
         * <p>For an {@code @Entity}-annotated {@code Map} subclass, whose columns are its entries, every column is selected: {@code SELECT *}.</p>
         *
         * @param entityClass the entity class
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, is not an entity bean class, or has no selectable property
         */
        public CqlBuilder select(final Class<?> entityClass) throws IllegalArgumentException {
            return select(entityClass, false);
        }

        /**
         * Creates a SELECT statement for an entity class with optional sub-entity properties.
         *
         * <p>When includeSubEntityProperties is true, properties of nested entity objects are also
         * included in the selection, each prefixed with the table name of the nested entity's class and aliased
         * with its property path (an {@code Addr} property {@code home} selects {@code addr.street AS "home.street"};
         * see the class documentation). This only renders column paths; it does not join related tables. The paths
         * must identify fields of UDT columns in the selected table for Cassandra to accept the query.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * // Without sub-entities
         * String cql1 = PSC.select(Order.class, false)
         *                  .from("orders")
         *                  .build().query();
         *
         * // With sub-entities (includes nested object properties)
         * String cql2 = PSC.select(Order.class, true)
         *                  .from("orders")
         *                  .build().query();
         * }</pre>
         *
         * @param entityClass the entity class
         * @param includeSubEntityProperties Whether to include properties of nested entity objects (a nested entity of {@code entityClass}
         *        itself, such as the parent of a tree node, or without columns has none and is left out)
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, is not an entity bean class, or has no selectable property
         */
        public CqlBuilder select(final Class<?> entityClass, final boolean includeSubEntityProperties) throws IllegalArgumentException {
            return select(entityClass, includeSubEntityProperties, null);
        }

        /**
         * Creates a SELECT statement for an entity class with excluded properties.
         *
         * <p>This method selects all properties from the entity class except those specified in
         * the exclusion set. This is useful for queries that need most but not all properties.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Set<String> excluded = N.asSet("password", "secretKey");
         * String cql = PSC.select(Account.class, excluded)
         *                 .from("account")
         *                 .build().query();
         * // Selects all Account properties except password and secretKey
         * }</pre>
         *
         * @param entityClass the entity class
         * @param excludedPropNames properties to exclude from selection
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null or is not an entity bean class, or entityClass is a {@code Map} entity class (which selects {@code *}) and excludedPropNames is not empty,
         *         or no property remains after the exclusions
         */
        public CqlBuilder select(final Class<?> entityClass, final Set<String> excludedPropNames) throws IllegalArgumentException {
            return select(entityClass, false, excludedPropNames);
        }

        /**
         * Creates a SELECT statement for an entity class with sub-entities and exclusions.
         *
         * <p>This method provides full control over entity property selection, allowing both
         * inclusion of sub-entity properties and exclusion of specific properties. A property is excluded when
         * {@code excludedPropNames.contains(name)}, and a nested sub-entity column ({@code home.street}) also when the set
         * contains one of its dotted prefixes ({@code home}); the set's own membership rule applies, so a {@code SortedSet}
         * such as {@code new TreeSet<>(String.CASE_INSENSITIVE_ORDER)} keeps its comparator, with or without sub-entity
         * properties.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Set<String> excluded = N.asSet("internalNotes", "auditLog");
         * String cql = PSC.select(Order.class, true, excluded)
         *                 .from("orders")
         *                 .build().query();
         * // Selects all Order properties including sub-entities, except excluded ones
         * }</pre>
         *
         * @param entityClass the entity class
         * @param includeSubEntityProperties Whether to include properties of nested entity objects (a nested entity of {@code entityClass}
         *        itself, such as the parent of a tree node, or without columns has none and is left out)
         * @param excludedPropNames properties to exclude from selection
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null or is not an entity bean class, or entityClass is a {@code Map} entity class (which selects {@code *}) and excludedPropNames is not empty,
         *         or no property remains after the exclusions
         */
        public CqlBuilder select(final Class<?> entityClass, final boolean includeSubEntityProperties, final Set<String> excludedPropNames)
                throws IllegalArgumentException {
            N.checkArgNotNull(entityClass, SELECTION_PART_MSG);

            final boolean mapEntityClass = isMapEntityClass(entityClass);

            if (mapEntityClass && N.notEmpty(excludedPropNames)) {
                throw new IllegalArgumentException(
                        "A Map entity class has no fixed columns to exclude from: " + entityClass.getName() + "; select the wanted columns by name instead");
            }

            final CqlBuilder instance = createCqlBuilderInstance();

            return setUpOrRelease(instance, () -> {
                instance._op = OperationType.QUERY;
                instance.setEntityClass(entityClass);

                if (mapEntityClass) {
                    // A Map entity's columns are its entries, i.e. every column of the row (see isMapEntityClass): SELECT *,
                    // not its getters ("SELECT empty AS \"empty\"").
                    instance._propOrColumnNames = List.of(ALL_COLUMNS);
                } else if (N.isEmpty(excludedPropNames)) {
                    instance._propOrColumnNames = QueryUtil.selectPropNames(entityClass, includeSubEntityProperties, null);
                } else {
                    instance._propOrColumnNames = includeSubEntityProperties ? selectPropNamesWithSubEntities(entityClass, excludedPropNames)
                            : withoutExcluded(QueryUtil.selectPropNames(entityClass, false, null), excludedPropNames);
                }

                // Rejected here, as insert(Class, Set) does, rather than by the later from(...), whose IllegalStateException
                // ("Column names must be set by select() ...") blames a call the caller made correctly.
                if (N.isEmpty(instance._propOrColumnNames)) {
                    throw new IllegalArgumentException(noPropsMessage("No selectable property", entityClass, excludedPropNames));
                }
            });
        }

        /**
         * {@code QueryUtil.selectPropNames(entityClass, true, excludedPropNames)}, except that each name, and each dotted
         * prefix of a nested name, is tested with {@code excludedPropNames.contains(...)} itself.
         *
         * @param entityClass the entity bean class
         * @param excludedPropNames the non-empty excluded names
         * @return the select property names, sub-entity columns included, that are not excluded
         */
        private static List<String> selectPropNamesWithSubEntities(final Class<?> entityClass, final Set<String> excludedPropNames) {
            // WHY: with sub-entity properties QueryUtil matches the excluded names by String.startsWith (or, past eight names,
            // through a HashSet copy), not by asking the set as it does without them: new TreeSet<>(CASE_INSENSITIVE_ORDER)
            // holding "FIRSTNAME" kept firstName here only, and a raw-typed TreeSet<Integer> threw ArrayStoreException where
            // every other exclusion path of this builder excludes nothing. Same rule (a name is excluded when it, or one of its
            // dotted prefixes, is), with the set's own membership test.
            final List<String> propNames = QueryUtil.selectPropNames(entityClass, true, null);
            final List<String> result = new ArrayList<>(propNames.size());

            outer: for (final String propName : propNames) { //NOSONAR
                if (excludes(excludedPropNames, propName)) {
                    continue;
                }

                for (int dot = propName.indexOf('.'); dot >= 0; dot = propName.indexOf('.', dot + 1)) {
                    if (excludes(excludedPropNames, propName.substring(0, dot))) {
                        continue outer;
                    }
                }

                result.add(propName);
            }

            return result;
        }

        /**
         * Creates a complete SELECT FROM statement for an entity class.
         *
         * <p>This is a convenience method that combines select() and from() operations.
         * The table name is automatically derived from the entity class name or @Table annotation.
         * All property names are converted per the DSL's naming policy with appropriate aliases.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.selectFrom(Account.class)
         *                 .where(Filters.eq("status", "active"))
         *                 .build().query();
         * // Output: SELECT id AS "id", first_name AS "firstName", last_name AS "lastName", email AS "email", created_date AS "createdDate" FROM account WHERE status = ?
         * }</pre>
         *
         * <p>For an {@code @Entity}-annotated {@code Map} subclass, whose columns are its entries, every column is selected: {@code SELECT *}.</p>
         *
         * @param entityClass the entity class
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, is not an entity bean class or has no selectable property,
         *         or if its table name is not exactly one CQL table reference
         */
        public CqlBuilder selectFrom(final Class<?> entityClass) throws IllegalArgumentException {
            return selectFrom(entityClass, false);
        }

        /**
         * Compatibility overload for callers that supply a table alias.
         *
         * <p>Cassandra CQL does not support table aliases or alias-qualified column references.
         * Consequently, a non-empty {@code alias} is rejected instead of emitting invalid CQL.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * PSC.selectFrom(Account.class, "a"); // throws IllegalArgumentException
         * }</pre>
         *
         * @param entityClass the entity class
         * @param alias unsupported table alias; must be {@code null} or empty
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, alias is non-empty, or entityClass is not an entity
         *         bean class or has no selectable property, or if its table name is not exactly one CQL table reference
         */
        public CqlBuilder selectFrom(final Class<?> entityClass, final String alias) throws IllegalArgumentException {
            return selectFrom(entityClass, alias, false);
        }

        /**
         * Creates a SELECT FROM statement with optional sub-entity properties.
         *
         * <p>This convenience method combines SELECT and FROM operations with control over
         * sub-entity inclusion. Cassandra has no JOIN or multi-table FROM, so requesting nested
         * entity tables is rejected instead of producing SQL-shaped text that Cassandra cannot execute.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.selectFrom(Order.class, false)
         *                 .where(Filters.gt("total", 100))
         *                 .build().query();
         * }</pre>
         *
         * @param entityClass the entity class
         * @param includeSubEntityProperties Whether to include properties of nested entity objects (a nested entity of {@code entityClass}
         *        itself, such as the parent of a tree node, or without columns has none and is left out)
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, is not an entity bean class or has no selectable property,
         *         or nested entity tables would be required, or if its table name is not exactly one CQL table reference
         */
        public CqlBuilder selectFrom(final Class<?> entityClass, final boolean includeSubEntityProperties) throws IllegalArgumentException {
            return selectFrom(entityClass, includeSubEntityProperties, null);
        }

        /**
         * Compatibility overload accepting an alias and a sub-entity option.
         *
         * <p>Cassandra CQL supports neither table aliases nor multi-table FROM clauses. A non-empty
         * alias, or a request that would require nested entity tables, is rejected.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * PSC.selectFrom(Order.class, "o", true); // throws IllegalArgumentException
         * }</pre>
         *
         * @param entityClass the entity class
         * @param alias unsupported table alias; must be {@code null} or empty
         * @param includeSubEntityProperties Whether to include properties of nested entity objects (a nested entity of {@code entityClass}
         *        itself, such as the parent of a tree node, or without columns has none and is left out)
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, alias is non-empty, entityClass is not an entity
         *         bean class or has no selectable property, or nested entity tables would be required, or if its table name
         *         is not exactly one CQL table reference
         */
        public CqlBuilder selectFrom(final Class<?> entityClass, final String alias, final boolean includeSubEntityProperties) throws IllegalArgumentException {
            return selectFrom(entityClass, alias, includeSubEntityProperties, null);
        }

        /**
         * Creates a SELECT FROM statement with excluded properties.
         *
         * <p>This convenience method creates a complete SELECT FROM statement while excluding
         * specific properties from the selection.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Set<String> excluded = N.asSet("password", "secretKey");
         * String cql = PSC.selectFrom(Account.class, excluded)
         *                 .where(Filters.eq("active", true))
         *                 .build().query();
         * // Selects all properties except password and secretKey
         * }</pre>
         *
         * @param entityClass the entity class
         * @param excludedPropNames properties to exclude from selection
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null or is not an entity bean class, or if its table name
         *         is not exactly one CQL table reference, or entityClass is a {@code Map} entity class (which selects {@code *}) and excludedPropNames is not empty,
         *         or no property remains after the exclusions
         */
        public CqlBuilder selectFrom(final Class<?> entityClass, final Set<String> excludedPropNames) throws IllegalArgumentException {
            return selectFrom(entityClass, false, excludedPropNames);
        }

        /**
         * Compatibility overload accepting an alias and excluded properties.
         *
         * <p>Cassandra CQL does not support table aliases, so a non-empty alias is rejected.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Set<String> excluded = N.asSet("password");
         * PSC.selectFrom(Account.class, "a", excluded); // throws IllegalArgumentException
         * }</pre>
         *
         * @param entityClass the entity class
         * @param alias unsupported table alias; must be {@code null} or empty
         * @param excludedPropNames properties to exclude from selection
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, alias is non-empty, or entityClass is not an entity
         *         bean class, or if its table name is not exactly one CQL table reference, or entityClass is a {@code Map} entity class (which selects {@code *}) and excludedPropNames is not empty,
         *         or no property remains after the exclusions
         */
        public CqlBuilder selectFrom(final Class<?> entityClass, final String alias, final Set<String> excludedPropNames) throws IllegalArgumentException {
            return selectFrom(entityClass, alias, false, excludedPropNames);
        }

        /**
         * Creates a SELECT FROM statement with sub-entities and exclusions.
         *
         * <p>This method provides control over both sub-entity inclusion and property exclusion
         * without introducing a table alias.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Set<String> excluded = N.asSet("internalData");
         * String cql = PSC.selectFrom(Order.class, false, excluded)
         *                 .where(Filters.and(Filters.ge("orderDate", startDate), Filters.le("orderDate", endDate)))
         *                 .build().query();
         * // Excludes internalData and uses CQL-supported range relations
         * }</pre>
         *
         * @param entityClass the entity class
         * @param includeSubEntityProperties Whether to include properties of nested entity objects (a nested entity of {@code entityClass}
         *        itself, such as the parent of a tree node, or without columns has none and is left out)
         * @param excludedPropNames properties to exclude from selection
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null or is not an entity bean class, or nested entity
         *         tables would be required, or if its table name is not exactly one CQL table reference, or entityClass is a {@code Map} entity class (which selects {@code *}) and excludedPropNames is not empty,
         *         or no property remains after the exclusions
         */
        public CqlBuilder selectFrom(final Class<?> entityClass, final boolean includeSubEntityProperties, final Set<String> excludedPropNames)
                throws IllegalArgumentException {
            return selectFrom(entityClass, null, includeSubEntityProperties, excludedPropNames);
        }

        /**
         * Creates a complete SELECT FROM statement with all options.
         *
         * <p>This compatibility overload allows callers to pass all legacy options, but Cassandra
         * CQL supports neither table aliases nor multi-table FROM clauses. Unsupported combinations
         * are rejected rather than rendered.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Set<String> excluded = N.asSet("password", "internalNotes");
         * PSC.selectFrom(Account.class, "a", true, excluded); // throws IllegalArgumentException
         * }</pre>
         *
         * @param entityClass the entity class
         * @param alias unsupported table alias; must be {@code null} or empty
         * @param includeSubEntityProperties Whether to include properties of nested entity objects (a nested entity of {@code entityClass}
         *        itself, such as the parent of a tree node, or without columns has none and is left out)
         * @param excludedPropNames properties to exclude from selection
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null, alias is non-empty, entityClass is not an entity
         *         bean class, or nested entity tables would be required, or if its table name is not exactly one CQL
         *         table reference, or entityClass is a {@code Map} entity class (which selects {@code *}) and excludedPropNames is not empty,
         *         or no property remains after the exclusions
         */
        public CqlBuilder selectFrom(final Class<?> entityClass, final String alias, final boolean includeSubEntityProperties,
                final Set<String> excludedPropNames) throws IllegalArgumentException {
            N.checkArgNotNull(entityClass, SELECTION_PART_MSG);

            if (Strings.isNotEmpty(alias)) {
                throw new IllegalArgumentException("Cassandra CQL does not support table aliases: " + alias);
            }

            final CqlBuilder instance = select(entityClass, includeSubEntityProperties, excludedPropNames);

            return setUpOrRelease(instance, () -> {
                // Ask the selected names, not the class: the exclusions may have removed every nested property, and select(..)
                // adds none for a sub-entity of the class itself (Node parent). Only the name of a nested property
                // ("home.street") has a dot.
                if (includeSubEntityProperties) {
                    for (final String propName : instance._propOrColumnNames) {
                        if (propName.indexOf('.') >= 0) {
                            throw new IllegalArgumentException(
                                    "Cassandra CQL does not support the multi-table FROM clause required by nested entity properties");
                        }
                    }
                }

                instance.from(entityClass);
            });
        }

        /**
         * Creates a COUNT(*) query for a table.
         *
         * <p>Convenience method for generating count queries. This is equivalent to
         * {@code select("count(*)").from(tableName)} but more expressive.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.count("account")
         *                 .where(Filters.eq("status", "active"))
         *                 .build().query();
         * // Output: SELECT count(*) FROM account WHERE status = ?
         * }</pre>
         *
         * @param tableName the name of the table to count rows from
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if {@code tableName} is not exactly one CQL table reference
         */
        public CqlBuilder count(final String tableName) throws IllegalArgumentException {
            N.checkArgNotEmpty(tableName, SELECTION_PART_MSG);
            checkCqlTableReference(tableName, cs.tableName);

            final CqlBuilder instance = select(COUNT_ALL_LIST);

            return setUpOrRelease(instance, () -> instance.from(tableName));
        }

        /**
         * Creates a COUNT(*) query for an entity class.
         *
         * <p>The table name is derived from the entity class name or @Table annotation.
         * This is a convenient way to count rows with entity class mapping for proper
         * property name conversion in WHERE conditions.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * String cql = PSC.count(Account.class)
         *                 .where(Filters.eq("status", "active"))
         *                 .build().query();
         * // Output: SELECT count(*) FROM account WHERE status = ?
         * }</pre>
         *
         * @param entityClass the entity class
         * @return a new CqlBuilder instance for method chaining
         * @throws IllegalArgumentException if entityClass is null or is not an entity bean class, or if its table name
         *         is not exactly one CQL table reference
         */
        public CqlBuilder count(final Class<?> entityClass) throws IllegalArgumentException {
            N.checkArgNotNull(entityClass, SELECTION_PART_MSG);

            final CqlBuilder instance = select(COUNT_ALL_LIST);

            return setUpOrRelease(instance, () -> instance.from(entityClass));
        }

        /**
         * Creates a condition-only builder for the given condition with entity class mapping,
         * the CQL counterpart of the parent {@code SqlBuilder}'s {@code renderCondition(Condition, Class)}.
         *
         * <p>This method is useful for generating just the WHERE clause portion of a query
         * with proper property-to-column name mapping. The resulting builder is condition-only: it emits
         * no {@code SELECT}/{@code FROM} and adds no clause keyword of its own. A plain predicate renders bare
         * ({@code first_name = ?}), while a clause or {@code Criteria} argument renders with its own keywords
         * ({@code WHERE first_name = ? LIMIT 3}). Call {@code .build().query()} on the returned builder to obtain
         * the CQL text.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Condition cond = Filters.and(
         *     Filters.eq("firstName", "John"),
         *     Filters.ge("loginCount", 10)
         * );
         *
         * String cql = PSC.renderCondition(cond, Account.class).build().query();
         * // Output: first_name = ? AND login_count >= ?
         * }</pre>
         *
         * @param cond the condition to render (must not be {@code null})
         * @param entityClass the entity class for property mapping, or {@code null} to render the
         *        property names with the DSL's naming policy only (no entity-based column mapping)
         * @return a new condition-only CqlBuilder instance containing the rendered condition
         * @throws IllegalArgumentException if {@code cond} is {@code null}, uses a condition unsupported by CQL (such as OR, BETWEEN,
         *         NOT IN, or a subquery), contains a null comparison or IN value, or has an empty junction/IN list; or if it
         *         is a HAVING clause, a set-operation clause (UNION, UNION ALL, INTERSECT, EXCEPT or MINUS), a {@code GroupBy}
         *         clause whose sort list carries a direction, a {@code Limit} that skips rows, names an offset in its
         *         expression ({@code Filters.limit("LIMIT 10 OFFSET 0")}) or renders {@code FETCH ... ROWS ONLY}, or a
         *         {@code Criteria} carrying any of them or a {@code DISTINCT ON (...)} or {@code DISTINCTROW} select modifier
         *         (CQL has none of these clauses; see {@link CqlBuilder#append(Condition)})
         * @throws IllegalStateException if {@code cond} is a {@code Criteria} carrying joins or a select modifier such as
         *         {@code DISTINCT}: a condition-only builder has no SELECT segment for them to attach to
         */
        public CqlBuilder renderCondition(final Condition cond, final Class<?> entityClass) throws IllegalArgumentException {
            N.checkArgNotNull(cond, cs.cond);

            final CqlBuilder instance = createCqlBuilderInstance();

            return setUpOrRelease(instance, () -> {
                instance.setEntityClass(entityClass);
                instance._op = OperationType.QUERY;
                instance._isForConditionOnly = true;
                instance.append(cond);
            });
        }
    }

}
