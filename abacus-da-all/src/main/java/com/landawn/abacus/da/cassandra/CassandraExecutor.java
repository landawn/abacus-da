/*
 * Copyright (C) 2024 HaiYang Li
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

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.IntFunction;

import com.datastax.oss.driver.api.core.AllNodesFailedException;
import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.ProtocolVersion;
import com.datastax.oss.driver.api.core.cql.BatchStatement;
import com.datastax.oss.driver.api.core.cql.BatchStatementBuilder;
import com.datastax.oss.driver.api.core.cql.BatchType;
import com.datastax.oss.driver.api.core.cql.BoundStatement;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.PreparedStatement;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.Statement;
import com.datastax.oss.driver.api.core.data.CqlDuration;
import com.datastax.oss.driver.api.core.data.CqlVector;
import com.datastax.oss.driver.api.core.data.TupleValue;
import com.datastax.oss.driver.api.core.data.UdtValue;
import com.datastax.oss.driver.api.core.session.Session;
import com.datastax.oss.driver.api.core.type.DataType;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.api.core.type.codec.CodecNotFoundException;
import com.datastax.oss.driver.api.core.type.codec.TypeCodec;
import com.datastax.oss.driver.api.core.type.codec.TypeCodecs;
import com.datastax.oss.driver.api.core.type.codec.registry.CodecRegistry;
import com.datastax.oss.driver.api.core.type.codec.registry.MutableCodecRegistry;
import com.datastax.oss.driver.api.core.type.reflect.GenericType;
import com.datastax.oss.protocol.internal.ProtocolConstants;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.exception.DuplicateResultException;
import com.landawn.abacus.exception.ParsingException;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolFactory;
import com.landawn.abacus.pool.Poolable;
import com.landawn.abacus.pool.PoolableAdapter;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.IntFunctions;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.RowDataset;
import com.landawn.abacus.util.SK;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.u.Nullable;
import com.landawn.abacus.util.u.Optional;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.Stream;

import lombok.Builder;
import lombok.Data;
import lombok.experimental.Accessors;

/**
 * Primary Cassandra database executor providing high-level CQL operations and result mapping.
 *
 * <p>The CassandraExecutor wraps the DataStax Cassandra Java Driver, offering simplified database
 * operations while preserving full access to Cassandra-specific features. It provides synchronous
 * (this class) and asynchronous (via {@link #async()}) execution modes, comprehensive parameter
 * binding support, and automatic result set mapping to Java objects.</p>
 *
 * <p><b>Naming convention:</b> this executor uses the abacus "house" CRUD vocabulary shared by the
 * {@code Condition}/{@code SqlBuilder}-based executors (Cassandra, BigQuery): {@code get}/{@code gett},
 * {@code findFirst}, {@code list}, {@code query} (returns a {@code Dataset}), {@code stream},
 * {@code exists}, {@code count}, and {@code insert}/{@code update}/{@code delete} (plus the
 * {@code batchInsert}/{@code batchUpdate}/{@code batchDelete} helpers). Driver-native method names are
 * intentionally not exposed; contrast the driver-passthrough executors (HBase, DynamoDB, Cosmos, Neo4j),
 * which keep their underlying driver's vocabulary.</p>
 *
 * <h2>Prepared Statement Caching</h2>
 * <p>Parameterized queries are parsed once via {@link ParsedCql} (which also extracts {@code :name}
 * named-parameter positions) and prepared on first use. The {@link PreparedStatement} is pooled
 * (keyed by the resolved CQL text) up to {@code POOLABLE_LENGTH} characters of query text, so
 * subsequent identical CQL strings reuse the cached server-side preparation; a fresh
 * {@link BoundStatement} is created from the cached preparation on every call. Bind values are
 * positionally bound after parameter-name resolution and type conversion against the
 * prepared statement's metadata (see <i>Number and Blob Conversion</i> below for the conversions that are rejected).
 * For a {@code timestamp} column (driver type {@link java.time.Instant}) a
 * {@link java.time.LocalDateTime} is bound as the instant of its wall-clock time in the JVM default time zone (as the
 * driver 3 executor and a raw {@link CqlBuilder} literal store it), a {@link java.time.LocalDate} as the start of that day in
 * the JVM default time zone (as the driver 3 executor stores it), and a {@link java.time.ZonedDateTime} or
 * {@link java.time.OffsetDateTime} as the instant it denotes; a {@code timestamp} read into a {@code LocalDateTime},
 * {@code ZonedDateTime} or {@code OffsetDateTime} target or bean property is that instant expressed in the JVM default
 * time zone (use {@code withZoneSameInstant(ZoneOffset.UTC)}, or {@code withOffsetSameInstant} for an {@code OffsetDateTime}, for
 * UTC), as the driver 3 executor reads it, and one read into a {@code LocalDate}, {@code LocalTime} or {@code OffsetTime}
 * target or property is that instant's date or time of day in the JVM default time zone (the driver 3 executor reads a
 * {@code LocalDate} or {@code LocalTime} the same way). A {@code date} column read into a {@code LocalDateTime} target or
 * property is the start of that day, and one read into an {@code Instant}, {@code ZonedDateTime} or {@code OffsetDateTime}
 * the start of that day in the JVM default time zone (the instant a {@code Date} target receives). An {@code inet} column read
 * into a {@code String} target or property is the address text (for example {@code "127.0.0.1"}, not the
 * {@code "/127.0.0.1"} of {@code InetAddress.toString()}), as is an {@link java.net.InetAddress} bound to a {@code text}
 * column; so is one read into any other text target: a type a {@code String} is an instance of and the address is not
 * ({@code CharSequence}, {@code Comparable}), and a {@code StringBuilder} or {@code StringBuffer}, which receives that text as
 * such (a {@code Serializable} or {@code Object} target holds the {@code InetAddress} itself).</p>
 *
 * <h2>UDT and Tuple Values</h2>
 * <p>A UDT or tuple value, alone or as an element, key or value of a {@code list}, {@code set} or {@code map} column or UDT
 * field, is read as {@link #toEntity(Row, Class)} describes: into a map as the UDT's field map, into a bean, or into a
 * {@code String}, {@code CharSequence}, {@code StringBuilder} or {@code StringBuffer} target as its CQL text (a tuple, which has
 * no field names, is rejected for a map or bean); so is a UDT or tuple column read as a single value
 * ({@code queryForSingleValue(Addr.class, ...)}, {@code queryForSingleValue(Map.class, ...)}) or into a typed array row
 * ({@code Map[]}, {@code Addr[]}). A {@code list}, {@code set} or {@code map} holding UDT or tuple values (as the driver decodes them)
 * read into a text target ({@code String}, {@code CharSequence}, {@code StringBuilder}, {@code StringBuffer}, alone or in an
 * {@code Optional}-like wrapper or as an element of a collection of text) is its CQL literal, for example
 * {@code [{street:'x',zip:9}]} or {@code {'k':(1,'a')}}. A UDT's field map binds back: a {@code Map} bound to a UDT column,
 * and the {@code Map} elements, keys and values bound for the UDTs of a {@code list}, {@code set} or {@code map} column, that
 * neither the column's codec nor a registered codec accepts, are written as that UDT, each field from the entry named exactly
 * after it and {@code null} without one (as a {@code UDTCodec<Map>} writes one, a nested UDT's {@code Map} included),
 * provided the {@code Map} has an entry named after at least one of the UDT's fields. Field names are matched exactly
 * (case-sensitively, by the field's internal name), entries naming no field are ignored, and a {@code Map} naming no field
 * at all (an empty one, a misspelled or differently cased name) is never written as a UDT of {@code null} fields: bound to the
 * column (or as an element, key or value of its collection) it is bound unchanged and rejected by the driver, and given for a
 * nested UDT at any depth (a UDT field of such a {@code Map}, or a UDT element, key or value of a collection field), as for
 * the value or a nested UDT of a {@code UDTCodec<Map>}, it fails with a {@link CodecNotFoundException} whose message
 * names the field by its path ({@code inn.street}). A UDT read into a {@code Map} names every field ({@code null} ones too, a
 * {@code null} nested UDT as {@code null}), so it is written back unchanged. To write a UDT whose fields are all
 * {@code null}, bind a {@code Map} with a field mapped to {@code null}, or a {@link UdtValue}. See
 * {@link #prepareStatement(String, Object...)} for a single {@code Map} parameter.</p>
 *
 * <h2>Vector Values</h2>
 * <p>A Cassandra 5 {@code vector<...>} column, which the driver decodes as a {@link CqlVector}, is read as the list of its
 * elements: into a collection or object-array property or target ({@code List<Float>}, {@code Float[]}, {@code Set<Float>},
 * {@code Optional<List<Float>>}, {@code List<String>}, a {@code List.class} single value), each element converted to the declared
 * element type as an element of a {@code list} column is; into a text target as the vector's text with each element's text
 * ({@code [1.5, 2.0, 3.25]}, a {@code blob} element as its base64 text, a UDT element as its CQL text), also where the vector is
 * an element, key or value of a {@code list}, {@code set} or {@code map} read into text; into a primitive array
 * ({@code float[]}, {@code int[]}) as the list of its elements is converted, as for a {@code list} column.
 * A {@code List}, {@code Set} or array (not a {@code byte[]}) bound to a {@code vector} column that no codec (a registered one
 * included) accepts is bound as a {@code CqlVector} of its elements, each converted to the vector's element type as a value bound
 * to a column of that type is (a lossy number is rejected); the driver checks the dimension. So is one given for a
 * {@code vector} field of a UDT (by a field {@code Map}, a bean of a {@code UDTCodec}) and for a {@code vector} element, key or
 * value of a {@code list}, {@code set} or {@code map} column or field.</p>
 *
 * <h2>Boolean Conversion</h2>
 * <p>Column reads into {@code Boolean}/{@code boolean} targets and bind values for {@code boolean} columns follow the strict
 * rule described under <i>Boolean Conversion</i> in {@link CassandraExecutorBase}: only an {@code int}, {@code smallint} or
 * {@code tinyint} value {@code 1} (true), {@code 0} or {@code -1} (both false), and the text {@code 1}, {@code 0}, {@code -1},
 * {@code y}, {@code Y}, {@code n}, {@code N}, {@code true} or {@code false} (any case) convert. Text is read without its
 * leading and trailing padding ({@code " Y "} converts), and empty or whitespace-only text converts to {@code false} for a
 * {@code boolean} and a {@code Boolean} target alike. Any other value read, including
 * every {@code bigint}, {@code double} or {@code decimal} value and a {@code count(*)} result, throws
 * {@link IllegalArgumentException}; a bind value the rule rejects (a {@code Long 1L}, the text {@code "yes"}) is bound
 * unchanged and fails with a {@link CodecNotFoundException}.</p>
 *
 * <h2>Number and Blob Conversion</h2>
 * <p>A bind value converted to its column's type must keep its number: a number with a fractional part (for example a
 * {@code Double}, {@code Float} or {@code BigDecimal} {@code 1.5}, or an abacus {@code Fraction} {@code 3/2}) bound to an integer
 * column ({@code tinyint}, {@code smallint}, {@code int}, {@code bigint}, {@code varint} or {@code counter}), and a finite number
 * beyond the range of a {@code float} or {@code double} column (for example {@code 1e300} for a {@code float}), are rejected with
 * an {@link IllegalArgumentException} naming the parameter, the value and the column's CQL type, instead of being bound truncated
 * or as {@code Infinity}. So is a number bound to a {@code timestamp} column (epoch milliseconds) that is not a whole number
 * within the {@code long} range (a fractional, {@code NaN}, infinite or overflowing one, for example {@code 1.5}), which a
 * {@code timestamp} UDT field rejects too (with the driver's {@link CodecNotFoundException}); {@code Long.MIN_VALUE} and
 * {@code Long.MAX_VALUE} bind. The same rule applies to a number bound to a {@code date} or {@code time} column, which is
 * converted as epoch milliseconds in the JVM default time zone (its day, or its time of day): {@code 1.5} is rejected, while a
 * whole number of milliseconds within the {@code long} range binds, except that for a {@code date} column its day must lie in
 * the range a CQL {@code date} holds ({@code -5877641-06-23} to {@code +5881580-07-11}, the days an {@code int} counts from the
 * epoch). A value converted to a day outside that range (from a number such as {@code Long.MAX_VALUE}, an {@code Instant}, a
 * {@code Date} or text) is rejected too, as the driver would store another day (an {@code Instant} beyond the range of a
 * {@code LocalDate} itself, such as {@code Instant.MAX}, has no day to convert to: it is bound unchanged, and the driver rejects
 * it with a {@link CodecNotFoundException}), and so is a {@link java.time.LocalDate} outside
 * it that is bound as is: for a {@code date} column (bare or in an {@code Optional}-like wrapper), as an element, key or value
 * of a {@code list}, {@code set} or {@code map} of dates, or for a {@code date} field of a UDT written from a bean or
 * {@code Map}. An exact conversion is bound ({@code 2.0} to an
 * {@code int} column binds {@code 2}), as is a number rounded to the nearest {@code float} or {@code double} ({@code 0.1} to a
 * {@code float} column binds {@code 0.1f}), and a value out of the integer column's range, or a {@code NaN} or infinite value
 * for it or for a {@code decimal} column, fails with {@link ArithmeticException}. This
 * check applies to binding only: a column value read into a narrower target (a {@code double} column into an {@code int}
 * property) is converted as {@code N.convert} converts it.
 * A {@code String} (or a {@code StringBuilder} or {@code StringBuffer}) bound to a {@code blob} column (or to a custom-type
 * column, which the driver also binds from a
 * {@link ByteBuffer}, or written to a {@code blob} UDT field) is base64 text: it is decoded into the
 * blob's bytes, and text that is not valid base64 is rejected with an {@link IllegalArgumentException}. A {@code blob} read into a
 * {@code String} target or bean property (including a nested dotted column and a UDT field read into a bean) is the base64 text
 * of the buffer's remaining bytes; the driver's buffer is not consumed. {@code byte[]} and {@link ByteBuffer} targets receive the
 * blob's bytes, and a {@code ByteBuffer} bound to a {@code text} column is the base64 text of its remaining bytes, which a
 * {@code text} column read into a {@code ByteBuffer} target or property (alone, in an {@code Optional}-like wrapper or as an
 * element of a collection or array) decodes into a buffer of those bytes, positioned at 0. A {@code list}, {@code set} or
 * {@code map} column read into a text target ({@code String}, {@code CharSequence}, {@code StringBuilder}, {@code StringBuffer},
 * alone or in an {@code Optional}-like wrapper; not a {@code Comparable} or {@code Object}) is the text of the collection of each
 * element's text, as a {@code List<String>} (or {@code Map<String, String>}) target of the same column holds it: a blob's base64
 * text, an {@code inet}'s address text, a {@code timestamp}'s ISO-8601 text ({@code ["2020-01-02T03:04:05.678Z"]}), the text of
 * a {@code date}, {@code time}, {@code duration} or {@code uuid}; numbers and booleans are written as such ({@code [1, 2]}), and
 * one holding UDT or tuple values is its CQL literal (see <i>UDT and Tuple Values</i>). A {@code map} (a column, a UDT field or
 * an element) read into a collection or array of text ({@code List<String>}, {@code Set<String>}, {@code String[]}, also in an
 * {@code Optional}-like wrapper or as the value type of a UDT's field map) is that container of one element, the map's text as
 * a {@code String} target of it holds it (a {@code map<text, blob>} as one element of the form {@code {"k": "QUI="}}). A value of
 * another JDK or abacus class bound to a {@code blob} column (a {@code Boolean} or a number, for example), except a value wrapper (see
 * below), is bound unchanged, and the driver rejects it with a {@link CodecNotFoundException}; a value of an application class is
 * converted by {@code N.convert}, which
 * applies a converter registered for its class with {@code N.registerConverter}, and is bound unchanged (rejected by the driver) when
 * that conversion yields a buffer with bytes before its position and none after it, which has no content to bind: {@code N.convert}'s
 * base64 reading of the value's text when no converter is registered (a driver {@code CqlDuration} or a Guava {@code UnsignedLong},
 * for example); a converter's empty buffer (position 0) is bound as an empty blob. An empty {@code Optional}-like
 * value (an empty {@code Optional} or {@code OptionalInt}, a {@code Nullable} or {@code Holder} of {@code null}, ...) bound to a
 * {@code blob} (or custom-type) column binds {@code NULL}, as for an {@code int} or {@code text} column. A present one, bound to
 * any column, binds as its content would: content that the column's codec or a registered codec (a {@code TypeCodec} for its
 * class) accepts is bound as is, and other content is converted by these rules (for a {@code blob} column a {@code ByteBuffer}, a
 * {@code byte[]}, base64 text or an application value its converter turns into a buffer); content that has no form for the column
 * is bound unchanged in its wrapper and rejected by the driver. A {@code blob} read into a target or bean property
 * that a {@code String} is an instance of and the buffer is not ({@code CharSequence}, {@code Serializable}, ...) receives the
 * base64 text, and one read into a {@code StringBuilder} or {@code StringBuffer} receives that text as such; a target the buffer
 * already is ({@code Object}, {@code Comparable}) and a collection or {@code Object[]} target hold the buffer itself, and a bean
 * property declared as a collection of an element type holds the blob converted to that type ({@code List<byte[]>}: its bytes,
 * {@code List<String>}: its base64 text; {@code List<Long>} is rejected). A {@code blob} read into a {@code java.util.Optional},
 * an abacus {@code Optional} or {@code Nullable}, or a {@code Holder} is that wrapper of the blob converted to its declared element
 * type by these rules, so a wrapper bound to a {@code blob} column reads back ({@code Optional<ByteBuffer>}: the buffer,
 * {@code Nullable<byte[]>}: its bytes, {@code Optional<String>}: its base64 text; {@code Optional<Long>} is rejected); a target
 * that declares no element type (a single-value {@code Optional.class}) holds the buffer, and a {@code NULL} column is an empty
 * wrapper (in an entity or single value; an {@code extractData} {@code Dataset} keeps {@code null}). A {@code blob} has no
 * other form: one read into a target or bean property of another type (a number or other primitive, a date/time type,
 * {@code UUID}, {@code Map}, a primitive {@code Optional} such as {@code OptionalInt}, a {@code CharSequence} class abacus
 * does not build from text such as {@code CharBuffer}, or an array whose element type is not {@code byte}, {@code ByteBuffer}
 * or a supertype of it, such as {@code String[]}) is rejected with an
 * {@link IllegalArgumentException}, unless that type is an application class whose abacus {@code Type} is a class of the
 * application's own (registered with {@code TypeFactory.registerType(Class, Type)}), which converts the buffer; a {@code Type} that
 * {@code TypeFactory.registerType} builds from to/from-string functions converts a value from its text only and is rejected like a
 * built-in one. A {@code ByteBuffer} bound to a column of a type without a blob form is bound
 * unchanged, which the driver rejects with a {@link CodecNotFoundException}.</p>
 *
 * <h2>Row Conversion with {@code N.convert}</h2>
 * <p>Loading this class registers a converter with abacus-common for driver rows, so {@code N.convert(row, targetClass)} maps a
 * {@link Row} as {@link #toList(ResultSet, Class)} maps each row: to a bean, a {@code Map}, a collection, an object array, or (for
 * a one-column row) a single value. abacus-common looks converters up by class and superclass but not by interface, so the
 * converter is registered for {@code Row.class} and for the driver's row implementation class
 * ({@code com.datastax.oss.driver.internal.core.cql.DefaultRow}). A target the row already is an instance of (such as
 * {@code Row} or {@code Object}) returns the row itself.</p>
 *
 * <h2>Batch Semantics</h2>
 * <p>Batch helpers accept a {@link BatchType}: {@link BatchType#LOGGED LOGGED} (the default when
 * {@code type} is {@code null}) uses Cassandra's batch log for
 * atomicity across partitions at the cost of extra coordination; {@link BatchType#UNLOGGED UNLOGGED}
 * skips the batch log (recommended only for single-partition batches); {@link BatchType#COUNTER
 * COUNTER} is required for counter mutations. Batches do <i>not</i> provide ACID transactions.</p>
 *
 * <h2>Consistency Levels &amp; Statement Settings</h2>
 * <p>Default consistency, serial consistency, page size, per-statement timeout, and query tracing from
 * {@link StatementSettings} are applied to every prepared/bound statement this executor builds
 * (via {@code prepareStatement}/{@code bind}/{@code prepareBatch*}). Caller-supplied {@link Statement}
 * instances passed to {@code execute}/{@code stream} are used as-is (executor settings are not applied).
 * Driver 4.19 (through 4.19.4) ignores a batch statement's own timeout (its {@code getTimeout()} returns {@code null}), so
 * a {@code prepareBatch*} statement runs with its execution profile's request timeout; its other settings apply.</p>
 *
 * <h2>Key Features</h2>
 * <ul>
 * <li><strong>Multiple Parameter Binding Styles:</strong>
 *     <ul>
 *     <li>Positional parameters: {@code SELECT * FROM users WHERE id = ?}</li>
 *     <li>Named parameters: {@code SELECT * FROM users WHERE id = :userId}</li>
 *     <li>Entity binding: Automatically maps entity properties to parameters</li>
 *     <li>Map binding: Uses map keys as parameter names</li>
 *     </ul>
 * </li>
 * <li><strong>Automatic Result Mapping:</strong>
 *     <ul>
 *     <li>Entity mapping: Maps result rows to POJOs</li>
 *     <li>Collection mapping: Supports List, Set, and Map result types</li>
 *     <li>Primitive type extraction: Direct extraction of single values</li>
 *     <li>Custom row mappers: Flexible result transformation</li>
 *     </ul>
 * </li>
 * <li><strong>Cassandra-Specific Operations:</strong>
 *     <ul>
 *     <li>Prepared statement caching with connection pooling</li>
 *     <li>Batch operations with configurable consistency levels</li>
 *     <li>TTL and timestamp support for data expiration</li>
 *     <li>Conditional operations (IF EXISTS, IF NOT EXISTS)</li>
 *     <li>Paging and streaming for large result sets</li>
 *     </ul>
 * </li>
 * <li><strong>Performance Optimizations:</strong>
 *     <ul>
 *     <li>PreparedStatement caching (keyed by resolved CQL text up to {@code POOLABLE_LENGTH}); a fresh BoundStatement per call</li>
 *     <li>Connection reuse and session management</li>
 *     <li>Asynchronous execution exposed via {@link #async()} returning ContinuableFuture-typed results</li>
 *     <li>Efficient type conversion and codec registry support</li>
 *     </ul>
 * </li>
 * </ul>
 *
 * <h3>Basic Usage Examples</h3>
 * <pre>{@code
 * // Initialize executor with session
 * CqlSession session = CqlSession.builder()
 *     .addContactPoint(new InetSocketAddress("127.0.0.1", 9042))
 *     .withLocalDatacenter("datacenter1")
 *     .build();
 *
 * CassandraExecutor executor = new CassandraExecutor(session);
 *
 * // Simple query execution
 * List<User> users = executor.list(User.class, "SELECT * FROM users WHERE status = ?", "active");
 *
 * // Entity-based operations
 * User user = new User("john", "john@example.com", "active");
 * executor.insert(user);
 *
 * // Named parameter binding
 * Optional<User> found = executor.findFirst(User.class,
 *     "SELECT * FROM users WHERE email = :email",
 *     N.asMap("email", "john@example.com"));
 *
 * // Asynchronous operations
 * ContinuableFuture<List<User>> futureUsers = executor.async().list(User.class,
 *     "SELECT * FROM users WHERE created_at > ?", yesterday);
 * }</pre>
 *
 * <h3>Advanced Features</h3>
 * <pre>{@code
 * // Custom statement settings
 * StatementSettings settings = StatementSettings.builder()
 *     .consistency(ConsistencyLevel.QUORUM)
 *     .timeout(Duration.ofSeconds(30))
 *     .fetchSize(1000)
 *     .build();
 *
 * CassandraExecutor executor = new CassandraExecutor(session, settings);
 *
 * // Batch operations
 * List<User> users = Arrays.asList(user1, user2, user3);
 * executor.batchInsert(users, BatchType.LOGGED);
 *
 * // Custom type codec registration
 * executor.registerTypeCodec(CustomType.class);
 *
 * // Streaming large result sets
 * try (Stream<User> userStream = executor.stream(User.class, "SELECT * FROM users")) {
 *     userStream.filter(user -> user.isActive())
 *              .forEach(System.out::println);
 * }
 * }</pre>
 *
 * <h3>CQL Builder Integration</h3>
 * <p>This executor integrates with the CqlBuilder for dynamic query construction:</p>
 * <pre>{@code
 * // Using CqlBuilder for dynamic queries
 * String cql = PSC.select("id", "name", "email")
 *                 .from("users")
 *                 .where(Filters.and(Filters.eq("status", "active"), Filters.gt("created_at", lastWeek)))
 *                 .orderBy("created_at")
 *                 .limit(100)
 *                 .build().query();
 *
 * List<User> recentUsers = executor.list(User.class, cql, "active", lastWeek);
 * }</pre>
 *
 * <h3>Thread Safety</h3>
 * <p>This class is thread-safe and designed for concurrent use. The underlying Cassandra session
 * and prepared statement pools are managed safely across multiple threads. However, applications
 * should properly manage the session lifecycle and call {@link #close()} when the executor
 * is no longer needed.</p>
 *
 * <h3>Resource Management</h3>
 * <p>The executor should be closed properly via {@link #close()} to release
 * underlying resources:</p>
 * <pre>{@code
 * CassandraExecutor executor = new CassandraExecutor(session);
 * try {
 *     // Perform database operations
 * } finally {
 *     executor.close();   // closes the session and releases cached statements
 * }
 * }</pre>
 *
 * @see CqlBuilder
 * @see CqlMapper
 * @see CassandraExecutorBase
 * @see ParsedCql
 * @see com.datastax.oss.driver.api.core.CqlSession
 * @see com.landawn.abacus.query.Filters
 */
public final class CassandraExecutor extends CassandraExecutorBase<Row, ResultSet, Statement<?>, PreparedStatement, BatchType> {

    static {
        final BiFunction<Row, Class<?>, Object> converter = (row, rowClass) -> readRow(rowClass, row);

        N.registerConverter(Row.class, converter);
        // WHY: abacus-common looks a converter up by the value's exact class and then its superclasses, never its interfaces,
        // so the Row.class registration alone never fires: every row the driver returns is a DefaultRow, and N.convert(row,
        // Bean.class) or N.convert(row, Map.class) threw ParsingException while N.convert(row, Object[].class) gave [row].
        // Registering the driver's concrete row class too makes N.convert map a row as toList/findFirst do.
        registerRowConverter("com.datastax.oss.driver.internal.core.cql.DefaultRow", converter);
    }

    /**
     * Registers {@code converter} for the driver's row class {@code className}. The class is internal to the driver, so it is
     * resolved by name; a driver version without it (or without it as a {@link Row}) is skipped, keeping only the
     * {@code Row.class} registration. A class that already has a converter keeps it (abacus registration is first-wins).
     */
    private static void registerRowConverter(final String className, final BiFunction<Row, Class<?>, Object> converter) {
        final Class<?> rowClass;

        try {
            rowClass = Class.forName(className, false, Row.class.getClassLoader());
        } catch (final ClassNotFoundException | LinkageError e) {
            return;
        }

        if (Row.class.isAssignableFrom(rowClass)) {
            N.registerConverter(rowClass.asSubclass(Row.class), converter);
        }
    }

    private static final Map<Integer, Class<?>> protocolCodeDataType = new HashMap<>();

    static {
        protocolCodeDataType.put(ProtocolConstants.DataType.BOOLEAN, Boolean.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.TINYINT, Byte.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.SMALLINT, Short.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.INT, Integer.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.COUNTER, Long.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.BIGINT, Long.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.FLOAT, Float.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.DOUBLE, Double.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.VARINT, BigInteger.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.DECIMAL, BigDecimal.class);

        protocolCodeDataType.put(ProtocolConstants.DataType.DATE, LocalDate.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.TIME, LocalTime.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.TIMESTAMP, Instant.class);

        protocolCodeDataType.put(ProtocolConstants.DataType.ASCII, String.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.VARCHAR, String.class);

        protocolCodeDataType.put(ProtocolConstants.DataType.INET, InetAddress.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.UUID, UUID.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.TIMEUUID, UUID.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.LIST, List.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.SET, Set.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.MAP, Map.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.TUPLE, TupleValue.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.DURATION, CqlDuration.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.UDT, UdtValue.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.BLOB, ByteBuffer.class);
        protocolCodeDataType.put(ProtocolConstants.DataType.CUSTOM, ByteBuffer.class);
    }

    private static final Logger logger = LoggerFactory.getLogger(CassandraExecutor.class);

    private final KeyedObjectPool<String, PoolableAdapter<PreparedStatement>> preparedStatementPool;

    private final CqlSession session;

    private final CodecRegistry codecRegistry;

    private final StatementSettings settings;

    private final AsyncCassandraExecutor asyncCassandraExecutor;

    /**
     * Creates a new CassandraExecutor with the specified Cassandra session.
     *
     * <p>This constructor initializes the executor with default settings and no CQL mapper.
     * The session should be properly configured with contact points, keyspace, and other
     * connection parameters before being passed to this constructor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CqlSession session = CqlSession.builder()
     *     .addContactPoint(new InetSocketAddress("127.0.0.1", 9042))
     *     .withLocalDatacenter("datacenter1")
     *     .withKeyspace("my_keyspace")
     *     .build();
     * CassandraExecutor executor = new CassandraExecutor(session); // ready to use; null session throws IllegalArgumentException
     * }</pre>
     *
     * @param session the Cassandra session to use for database operations
     * @throws IllegalArgumentException if {@code session} is {@code null}
     * @see CqlSession
     */
    public CassandraExecutor(final CqlSession session) throws IllegalArgumentException {
        this(session, null);
    }

    /**
     * Creates a new CassandraExecutor with the specified session and statement settings.
     *
     * <p>The statement settings configure defaults (consistency, timeout, page size, tracing)
     * applied to every prepared/bound statement this executor builds. Caller-supplied
     * {@link Statement} instances passed to {@code execute}/{@code stream} are not modified.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * StatementSettings settings = StatementSettings.builder()
     *     .consistency(ConsistencyLevel.QUORUM)
     *     .timeout(Duration.ofSeconds(30))
     *     .fetchSize(1000)
     *     .build();
     * CassandraExecutor executor = new CassandraExecutor(session, settings); // settings may be null (driver defaults are used)
     * }</pre>
     *
     * @param session the Cassandra session to use for database operations
     * @param settings default statement settings for statements this executor prepares/binds/batches, or null for defaults
     * @throws IllegalArgumentException if {@code session} is {@code null}
     * @see StatementSettings
     */
    public CassandraExecutor(final CqlSession session, final StatementSettings settings) throws IllegalArgumentException {
        this(session, settings, null);
    }

    /**
     * Creates a new CassandraExecutor with session, settings, and CQL mapper.
     *
     * <p>The CQL mapper provides access to pre-configured CQL statements stored in external
     * configuration files. This is useful for externalizing complex queries and maintaining
     * them separately from application code.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CqlMapper cqlMapper = CqlMapper.loadFrom("queries/user-queries.cql");
     * CassandraExecutor executor = new CassandraExecutor(session, settings, cqlMapper); // settings and cqlMapper may both be null
     * // Pass the mapper KEY (id) as the query; the executor resolves it via the CqlMapper:
     * ResultSet rs = executor.execute("findActiveUsers"); // "findActiveUsers" is looked up in cqlMapper
     * }</pre>
     *
     * @param session the Cassandra session to use for database operations
     * @param settings default statement settings, or null for defaults
     * @param cqlMapper CQL mapper containing pre-configured statements, or null if not needed
     * @throws IllegalArgumentException if {@code session} is {@code null}
     * @see CqlMapper
     */
    public CassandraExecutor(final CqlSession session, final StatementSettings settings, final CqlMapper cqlMapper) throws IllegalArgumentException {
        this(session, settings, cqlMapper, null);
    }

    /**
     * Creates a new CassandraExecutor with full configuration options.
     *
     * <p>This is the most comprehensive constructor, allowing full customization of executor
     * behavior. The naming policy controls how Java property names are mapped to Cassandra
     * column names, which is essential for entity-based operations.</p>
     *
     * <p>When {@code settings} is non-null it is defensively copied (so later mutations to the caller's
     * instance do not affect this executor). The {@link AsyncCassandraExecutor} returned by
     * {@link #async()} is created eagerly here and shares this executor's session, statement caches,
     * and codec registry.</p>
     *
     * <h4>Naming Policy Examples:</h4>
     * <ul>
     * <li>{@link NamingPolicy#SNAKE_CASE}: {@code firstName} &rarr; {@code first_name}</li>
     * <li>{@link NamingPolicy#SCREAMING_SNAKE_CASE}: {@code firstName} &rarr; {@code FIRST_NAME}</li>
     * <li>{@link NamingPolicy#CAMEL_CASE}: {@code firstName} &rarr; {@code firstName}</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * StatementSettings settings = StatementSettings.builder().consistency(ConsistencyLevel.QUORUM).build();
     * CqlMapper cqlMapper = CqlMapper.loadFrom("queries/user-queries.cql");
     *
     * CassandraExecutor executor = new CassandraExecutor(
     *     session, settings, cqlMapper, NamingPolicy.SNAKE_CASE); // entity prop firstName maps to column first_name
     *
     * // All four arguments except session are optional:
     * CassandraExecutor plain = new CassandraExecutor(
     *     session, null, null, null);                             // no settings/mapper; null namingPolicy defaults to SNAKE_CASE
     * }</pre>
     *
     * @param session the Cassandra session to use for database operations
     * @param settings default statement settings to apply to every prepared/bound statement built by
     *                 this executor, or {@code null} to apply no defaults (copied defensively)
     * @param cqlMapper CQL mapper containing pre-configured statements, or {@code null} if not needed
     * @param namingPolicy policy for mapping Java property names to column names; when {@code null},
     *                     {@link NamingPolicy#SNAKE_CASE} is used
     * @throws IllegalArgumentException if {@code namingPolicy} is not {@code SNAKE_CASE},
     *         {@code SCREAMING_SNAKE_CASE} or {@code CAMEL_CASE} (checked before {@code session}), or
     *         {@code session} is {@code null}
     * @see NamingPolicy
     */
    public CassandraExecutor(final CqlSession session, final StatementSettings settings, final CqlMapper cqlMapper, final NamingPolicy namingPolicy)
            throws IllegalArgumentException {
        super(cqlMapper, namingPolicy);
        this.session = N.checkArgNotNull(session, cs.session);
        codecRegistry = this.session.getContext().getCodecRegistry();

        if (settings == null) {
            this.settings = null;
        } else {
            this.settings = new StatementSettings().consistency(settings.consistency())
                    .serialConsistency(settings.serialConsistency())
                    .fetchSize(settings.fetchSize())
                    .timeout(settings.timeout())
                    .traceQuery(settings.traceQuery());
        }

        asyncCassandraExecutor = new AsyncCassandraExecutor(this);

        // The pool registers eviction and shutdown tasks. Allocate it last so failed session initialization
        // cannot leave an unreachable pool whose tasks keep it alive.
        preparedStatementPool = PoolFactory.createKeyedObjectPool(1024, 3000);
    }

    /**
     * Returns the underlying Cassandra session used by this executor.
     *
     * <p>This provides access to the raw Cassandra session for operations that are not
     * directly supported by this executor. Use with caution, as direct session usage
     * bypasses the executor's caching and optimization features.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CqlSession session = executor.session(); // returns the underlying CqlSession (never null)
     * Metadata metadata = session.getMetadata();
     * metadata.getKeyspaces().forEach((name, ks) -> System.out.println("Keyspace: " + name));
     * }</pre>
     *
     * @return the Cassandra session instance
     */
    public CqlSession session() {
        return session;
    }

    /**
     * Returns an asynchronous facade for this executor.
     *
     * <p>The returned {@link AsyncCassandraExecutor} shares the same {@link CqlSession}, prepared
     * statement cache, codec registry, and {@link StatementSettings} as this synchronous executor;
     * it merely exposes non-blocking variants of the same operations that return
     * {@code ContinuableFuture}-typed results. The async facade is created eagerly at construction and
     * is safe to call repeatedly.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async(); // returns the same facade on every call (executor.async() == executor.async())
     *
     * ContinuableFuture<List<User>> future = async.list(User.class,
     *     "SELECT * FROM users WHERE status = ?", "active"); // non-blocking; resolve with future.get()
     * }</pre>
     *
     * @return the {@link AsyncCassandraExecutor} bound to this executor's session
     */
    public AsyncCassandraExecutor async() {
        return asyncCassandraExecutor;
    }

    /**
     * Registers a custom type codec for the specified Java class.
     *
     * <p>This method registers a string-based codec that can serialize/deserialize
     * objects of the specified class to/from JSON strings. This is useful for storing
     * complex Java objects as text columns in Cassandra.</p>
     *
     * <p>The driver ignores a codec that collides with one it already has, logging a warning: registering a class that it
     * already maps to {@code text} (such as {@code String}), or the same class a second time, leaves the registry unchanged.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Register codec for custom class
     * executor.registerTypeCodec(Address.class); // Address now (de)serializes as a JSON TEXT column
     *
     * // Now Address objects can be used directly in CQL operations
     * User user = new User();
     * user.setAddress(new Address("123 Main St", "City", "12345"));
     * executor.insert(user);   // Address will be automatically serialized
     *
     * executor.registerTypeCodec(null); // throws IllegalArgumentException (null class)
     * }</pre>
     *
     * @param javaClazz the Java class for which to register a type codec
     * @throws IllegalStateException if the session exposes a read-only codec registry (checked before
     *         {@code javaClazz})
     * @throws IllegalArgumentException if {@code javaClazz} is {@code null}
     * @see #registerTypeCodec(MutableCodecRegistry, Class)
     */
    public void registerTypeCodec(final Class<?> javaClazz) throws IllegalStateException, IllegalArgumentException {
        if (!(codecRegistry instanceof final MutableCodecRegistry mutableCodecRegistry)) {
            throw new IllegalStateException("The session codec registry is not mutable; register the codec while building the driver context");
        }

        N.checkArgNotNull(javaClazz, cs.javaClazz);

        registerTypeCodec(mutableCodecRegistry, javaClazz);
    }

    /**
     * Registers a custom type codec for the specified Java class in the given codec registry.
     *
     * <p>This static utility method allows registration of type codecs in external codec
     * registries. The codec will handle automatic JSON serialization/deserialization for
     * the specified class type. A codec that collides with one the registry already has (a class it already maps to
     * {@code text}, such as {@code String}, or one registered before) is ignored by the driver, which logs a warning.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * MutableCodecRegistry registry = (MutableCodecRegistry) session.getContext().getCodecRegistry();
     * CassandraExecutor.registerTypeCodec(registry, CustomAddress.class); // CustomAddress now (de)serializes as a JSON TEXT column
     *
     * CassandraExecutor.registerTypeCodec(registry, null);                                   // throws IllegalArgumentException (null class)
     * CassandraExecutor.registerTypeCodec((MutableCodecRegistry) null, CustomAddress.class); // throws IllegalArgumentException (null registry)
     * }</pre>
     *
     * @param codecRegistry the mutable codec registry to register the codec in
     * @param javaClazz the Java class for which to register a type codec
     * @throws IllegalArgumentException if {@code codecRegistry} or {@code javaClazz} is {@code null}
     */
    public static void registerTypeCodec(final MutableCodecRegistry codecRegistry, final Class<?> javaClazz) throws IllegalArgumentException {
        N.checkArgNotNull(codecRegistry, cs.codecRegistry);
        N.checkArgNotNull(javaClazz, cs.javaClazz);

        codecRegistry.register(new StringCodec<>(javaClazz));
    }

    /**
     * Extracts all data from a Cassandra ResultSet into a Dataset.
     *
     * <p>This method converts a Cassandra ResultSet into an in-memory Dataset structure
     * that provides column-oriented access to the result data. This is useful for
     * analytical operations or when you need to work with result data in a tabular format.</p>
     *
     * <p>Column values retain their driver types, except nested {@link Row} values, which are
     * recursively flattened to {@code Object[]}.</p>
     *
     * <p>Remaining rows are decoded as pages are consumed, without first collecting the driver rows.
     * If decoding a row fails, that row has been consumed, but later rows are not drained.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, age FROM users");
     * Dataset dataset = CassandraExecutor.extractData(resultSet); // returns a Dataset with raw driver values, no type conversion
     * dataset.println();                                          // Print dataset in tabular format
     *
     * CassandraExecutor.extractData((ResultSet) null); // throws IllegalArgumentException (null result set)
     * }</pre>
     *
     * @param resultSet the Cassandra ResultSet to extract data from
     * @return a Dataset containing all rows and columns from the result set
     * @throws IllegalArgumentException if {@code resultSet} is {@code null}
     * @throws RuntimeException if fetching a remaining result page or decoding a column value fails
     * @see Dataset
     */
    public static Dataset extractData(final ResultSet resultSet) throws IllegalArgumentException, RuntimeException {
        return extractData(resultSet, null);
    }

    /**
     * Extracts data from a Cassandra ResultSet with type-aware column mapping.
     *
     * <p>This method extracts data from the ResultSet and attempts to perform type
     * conversion based on the target class. When a bean class is provided, each column value is converted to the declared type
     * of the property the column names (see below) by the rules {@link #toEntity(Row, Class)} applies to that property, so a
     * {@code Dataset} column holds what the entity's property would: the class-level read rules (for example a {@code blob} read
     * into a {@code String} is its base64 text), a parameterized collection, map, array or {@code Optional}-like property converted with its declared
     * element types, and a UDT or tuple value read as a field map, a bean or its CQL text. A {@code NULL} column stays
     * {@code null} (it is not an empty {@code Optional}-like value or a primitive default).</p>
     *
     * <p>When {@code targetClass} is {@code null}, {@code Map.class} (or any {@code Map} subtype), or
     * a non-bean type, scalar values retain their driver types. Nested {@link Row} values become maps
     * for a map target, or {@code Object[]} when no bean-property type is available.</p>
     *
     * <p>For a bean target, each column is typed by the property it names. A column a getter answers (the property's name, also
     * with a get/set/is/has prefix or in another case, or its {@code @Column} name) is typed by that getter's property. A column
     * that names a property backed only by a public field, by its own name or {@code @Column} name, is typed by that property even
     * when a getter-backed property answers the name only through a get/set/is/has-prefixed spelling (for example
     * {@code haschildren} for {@code hasChildren}, or {@code active_flag} for {@code @Column("active_flag") public String isActive}
     * beside {@code getActive()}), or only by ignoring case if the column names it exactly ({@code ID} for a {@code public String ID}
     * beside {@code getId()}); such a column is typed, as {@link #toEntity(Row, Class)} resolves it, by a property named after it
     * before one whose {@code @Column} name it is. Any other column is typed by the property the bean's {@code BeanInfo} resolves
     * it to, as toEntity resolves it, whether or not that property has a getter: so a column named after the
     * {@code @JsonXmlField} name or alias of a getter-backed property is typed by it ({@code nm} for
     * {@code @JsonXmlField(aliases = "nm") private Long name} reads as a {@code Long}), although binding a bean as named
     * parameters does not resolve such a name (see {@link #prepareStatement(String, Object...)}). A column matching no property
     * keeps its raw driver value.</p>
     *
     * <p>Remaining rows are mapped as pages are consumed, without first collecting the driver rows.
     * If mapping a row fails, that row has been consumed, but later rows are not drained. The {@code Dataset}'s columns are those
     * of the result set's column definitions; a row whose own definitions have other columns, or the same ones in another order (a
     * page after a schema change), is read by column name: a column it lacks is {@code null}, and one the result set's definitions
     * do not have is left out.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, age FROM users");
     * Dataset dataset = CassandraExecutor.extractData(resultSet, User.class); // column values converted to User property types
     *
     * // With Map.class (or null) no per-column conversion is performed:
     * ResultSet rs2 = session.execute("SELECT id, name, age FROM users");
     * Dataset raw = CassandraExecutor.extractData(rs2, Map.class);            // raw driver values, no conversion
     *
     * // Edge case: a null result set throws IllegalArgumentException
     * CassandraExecutor.extractData((ResultSet) null, User.class); // throws IllegalArgumentException
     * }</pre>
     *
     * @param resultSet the Cassandra ResultSet to extract data from
     * @param targetClass the entity class used to determine target column types; a map class, other non-bean
     *                    class, or {@code null} keeps scalar driver values unchanged
     * @return a Dataset with type-converted data based on the target class
     * @throws IllegalArgumentException if {@code resultSet} is {@code null}
     * @throws RuntimeException if the driver fails to fetch a remaining result page, decoding a column value fails, or a column value
     *         cannot be converted to the type of the matching {@code targetClass} property
     */
    public static Dataset extractData(final ResultSet resultSet, final Class<?> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(resultSet, cs.resultSet);

        final boolean isMap = targetClass != null && Map.class.isAssignableFrom(targetClass);
        // WHY: Beans.isBeanClass also accepts an @Entity-annotated Map subclass. Such a target is a map target, as for readRow and
        // toList: typing its columns by its Map getters (isEmpty() -> "empty") turned a nested row into an Object[] (or a single value
        // of the getter's type, failing strict Boolean conversion) instead of a map. Scalar values stayed raw either way (isMap).
        final boolean isEntity = !isMap && Beans.isBeanClass(targetClass);
        final ColumnDefinitions columnDefinitions = resultSet.getColumnDefinitions();
        final int columnCount = columnDefinitions.size();
        // Only a sizing hint: a faulty ResultSet reporting a negative count must not fail the extraction.
        final int initialRowCapacity = Math.max(0, resultSet.getAvailableWithoutFetching());

        final List<String> columnNameList = new ArrayList<>(columnCount);
        final List<List<Object>> columnList = new ArrayList<>(columnCount);
        final Class<?>[] columnClasses = new Class<?>[columnCount];
        final Type<?>[] columnTypes = new Type<?>[columnCount];
        final Map<String, String> columnToPropNameMap = isEntity ? QueryUtil.columnToPropNameMap(targetClass) : null;
        final BeanInfo entityInfo = isEntity ? ParserUtil.getBeanInfo(targetClass) : null;

        for (int i = 0; i < columnCount; i++) {
            columnNameList.add(columnDefinitions.get(i).getName().asInternal());
            columnList.add(new ArrayList<>(initialRowCapacity));
            if (isEntity) {
                final String columnName = columnNameList.get(i);
                Method method = Beans.getPropGetter(targetClass, columnName);
                String propName = null;

                if (fieldOnlyPropInfoShadowedByGetterAlias(targetClass, columnName, method) != null) {
                    // WHY: the getter lookup also accepts a get/set/is/has-prefixed spelling, so the column "haschildren" of a
                    // field-only property hasChildren was typed by a getter-backed property children (and failed to convert or
                    // was mis-typed), while toEntity, whose BeanInfo lookup ranks the exact name first, writes hasChildren.
                    // Type the column by that field-only property, as toEntity resolves it (the branch below).
                    method = null;
                } else if (method == null) {
                    propName = columnToPropNameMap.get(columnName);
                    method = propName == null ? null : Beans.getPropGetter(targetClass, propName);

                    if (fieldOnlyPropInfoShadowedByGetterAlias(targetClass, propName, method) != null) {
                        // WHY: the same prefix/case-tolerant getter lookup on the @Column route took a field-only property over too:
                        // the column "active_flag" of @Column("active_flag") public String isActive was typed by getActive() (an
                        // Integer), while toEntity writes isActive. Resolve the column in the branch below, in toEntity's order (a
                        // property named after the column first, then the field-only property its @Column name maps to).
                        method = null;
                    }
                }

                if (method != null) {
                    final java.lang.reflect.Type genericReturnType = method.getGenericReturnType();
                    final PropInfo propInfo = genericReturnType instanceof java.lang.reflect.TypeVariable
                            || genericReturnType instanceof java.lang.reflect.GenericArrayType ? entityInfo.getPropInfo(Beans.getPropNameByMethod(method))
                                    : null;

                    if (propInfo != null && propInfo.clazz != method.getReturnType() && method.getReturnType().isAssignableFrom(propInfo.clazz)) {
                        // WHY: a getter declared by a generic superclass (T getValue() or T[] getValues() of Base<T>, read on a class
                        // extending Base<Long>) returns the erasure of its type variable (Object, Object[]), so its column kept the raw driver
                        // value (an int as an Integer for a Long property, an inet as an InetAddress for a String one) or became an Object[]
                        // for a String[] one, where toEntity converts it for the property's resolved type. Type the column by that type.
                        columnClasses[i] = propInfo.clazz;
                        columnTypes[i] = propInfo.type;
                    } else {
                        columnClasses[i] = method.getReturnType();
                        columnTypes[i] = resolvedPropType(targetClass, method);
                    }
                } else {
                    // WHY: a property backed only by a public field has no getter, so its column kept the raw driver value (a blob as a
                    // ByteBuffer for a byte[] field, an inet as an InetAddress for a String one) where toEntity converts it. Resolve the
                    // column as toEntity does: the bean's own property names, then the @Column names; a column matching none stays raw.
                    PropInfo propInfo = entityInfo.getPropInfo(columnName);

                    if (propInfo == null && propName != null) {
                        propInfo = entityInfo.getPropInfo(propName);
                    }

                    columnClasses[i] = propInfo == null ? null : propInfo.clazz;
                    columnTypes[i] = propInfo == null ? null : propInfo.type;
                }
            } else {
                // null = no per-column conversion (raw driver values), per the documented contract for
                // non-bean targets; nested Row values still flatten through readRow below. Object[].class
                // here would force every scalar through N.convert(value, Object[].class) and wrap it.
                columnClasses[i] = isMap ? Map.class : null;
            }
        }

        Object propValue = null;
        // The declared type a UDT or tuple column value is converted to (toStructValue), resolved at its first such value.
        final Type<?>[] structTypes = new Type<?>[columnCount];
        // WHY: the columns were resolved by index from the result set's (first page's) definitions, but driver 4 builds new
        // definitions for every response that carries result metadata, so a later page (after a schema change, for example) may
        // hold other columns, or the same ones in another order: its values were read under the wrong names, or failed with
        // IndexOutOfBoundsException for fewer columns. Such a row is read by its own definitions, by column name (see
        // SameColumns, which compares a page's definitions once); a column it lacks is null, and a column the first page did not
        // have is not added. The index map is built once per distinct definitions instance.
        final SameColumns sameColumns = new SameColumns(columnDefinitions);
        ColumnDefinitions otherDefinitions = null;
        int[] otherIndexes = null;

        // Convert as pages are consumed so encoded driver rows are not retained alongside the entire Dataset.
        for (final Row row : resultSet) {
            final ColumnDefinitions rowDefinitions = row.getColumnDefinitions();
            int[] indexes = null;

            // A row without definitions (none to resolve its columns by) is read by position.
            if (rowDefinitions == null) {
                // Read by position.
            } else if (rowDefinitions == otherDefinitions) {
                // The differing definitions of the previous rows (of this page): already compared and mapped.
                indexes = otherIndexes;
            } else if (!sameColumns.test(rowDefinitions)) {
                otherIndexes = columnIndexes(columnDefinitions, rowDefinitions);
                otherDefinitions = rowDefinitions;
                indexes = otherIndexes;
            }

            for (int i = 0; i < columnCount; i++) {
                propValue = indexes == null ? row.getObject(i) : indexes[i] < 0 ? null : row.getObject(indexes[i]);

                if (propValue instanceof Row && (columnClasses[i] == null || !columnClasses[i].isAssignableFrom(Row.class))) {
                    columnList.get(i).add(readRow(columnClasses[i], (Row) propValue));
                } else if (propValue == null || targetClass == null || isMap || columnClasses[i] == null) {
                    columnList.get(i).add(propValue);
                } else if ((propValue instanceof UdtValue || propValue instanceof TupleValue) && !columnClasses[i].isInstance(propValue)) {
                    // WHY: a UDT or tuple value is converted by the rules toEntity applies (toStructValue): decodeValue's
                    // raw-class N.convert kept it whole in a List<Addr>, List<String> or Object[] property and as the bare value in a
                    // Map<String, Object>[] (toEntity failed with ParsingException for most of them), and read it into a Map as the
                    // getter map {type=...} on both paths.
                    if (structTypes[i] == null) {
                        // Resolved once per column (at its first UDT or tuple value), not per row.
                        structTypes[i] = columnTypes[i] != null ? columnTypes[i] : N.typeOf(columnClasses[i]);
                    }

                    columnList.get(i).add(toElementValue(structTypes[i], propValue));
                } else if (columnTypes[i] != null && (propValue instanceof Collection || propValue instanceof Map
                        || (columnClasses[i].isArray() && !columnClasses[i].getComponentType().isPrimitive() && !(propValue instanceof ByteBuffer))
                        || (isObjectWrapperClass(columnClasses[i]) && !columnClasses[i].isInstance(propValue))
                        || (propValue instanceof ByteBuffer && Collection.class.isAssignableFrom(columnClasses[i]))
                        || (!columnTypes[i].parameterTypes().isEmpty() && !columnClasses[i].isInstance(propValue) && !(propValue instanceof ByteBuffer)))) {
                    // Convert parameterized containers, typed arrays and Optional/Nullable/Holder wrappers with the declared
                    // element types so Dataset columns match toEntity instead of retaining raw ByteBuffer/Instant/InetAddress elements.
                    // WHY: any other single value for a parameterized property fell to decodeValue's raw-class N.convert, which
                    // put an int column's Integer into a List<String>, kept text "[1, 2]" whole in a List<Integer> and "RED" a String
                    // in a List<Color>, where toEntity holds "3", [1, 2] and RED; toElementValue converts it with the declared type,
                    // as toEntity does (a single non-text value as the one element, see isSingleElementOf; text by N.convert; an array
                    // other than byte[] element by element unless the element type is that array's type, see isArrayContainerOf;
                    // a byte[] as the one element). A blob
                    // read into a collection property is that collection of the blob converted to the element type, as toEntity reads
                    // it (WHY: a List<String> held the raw [HeapByteBuffer] where toEntity holds its base64 text ["AQI="]); a
                    // blob into any other property keeps the decodeValue route below (the blob rules); a UDT or tuple value takes
                    // the branch above.
                    columnList.get(i).add(toElementValue(columnTypes[i], propValue));
                } else if (columnClasses[i].isAssignableFrom(propValue.getClass())) {
                    columnList.get(i).add(propValue);
                } else {
                    columnList.get(i).add(decodeValue(propValue, columnClasses[i]));
                }
            }
        }

        // The public constructor copies every column (abacus-common 8.1.0+), holding the whole result twice. These lists are
        // built here, one per column, and never exposed or changed afterwards, so the Dataset can adopt them.
        return RowDataset.fromOwnedColumns(columnNameList, columnList);
    }

    // For each column of expected, the index of the column of the same name (the first one, compared exactly) in actual, or -1.
    private static int[] columnIndexes(final ColumnDefinitions expected, final ColumnDefinitions actual) {
        final int[] indexes = new int[expected.size()];

        for (int i = 0; i < indexes.length; i++) {
            final ColumnDefinition column = expected.get(i);
            indexes[i] = column == null || column.getName() == null ? -1 : actual.firstIndexOf(column.getName());
        }

        return indexes;
    }

    /**
     * Converts a Cassandra ResultSet to a typed List of objects.
     *
     * <p>This method processes all rows in the ResultSet and converts each row to an instance
     * of the specified target class. The conversion supports various target types including
     * entity classes, Map.class, arrays, collections, and basic types.</p>
     *
     * <p>Supported target class types:</p>
     * <ul>
     * <li><strong>Entity classes:</strong> POJOs with getter/setter methods matching column names</li>
     * <li><strong>Map.class:</strong> Each row becomes a {@code Map<String, Object>}</li>
     * <li><strong>Row.class, Object.class, or another supertype of Row:</strong> Returns raw Cassandra Row objects</li>
     * <li><strong>Object array classes:</strong> Each row becomes an Object[] or a typed object array (e.g. {@code String[]}),
     *     one element per column</li>
     * <li><strong>Collection classes:</strong> Each row becomes a List, Set, etc.</li>
     * <li><strong>Basic types:</strong> For single-column results (String, Integer, etc.); a primitive array class such as
     *     {@code long[]} is one of these: the single column (for example a {@code list<bigint>}) is converted to the array</li>
     * </ul>
     *
     * <p>For single-value targets, a {@code NULL} column maps to the default value of {@code targetClass}: the primitive
     * default for a primitive class token (for example, {@code 0} for {@code int.class}), an empty value for
     * {@code Optional}, {@code Nullable}, {@code OptionalInt} and similar types, and {@code null} for wrappers and other
     * reference types; use {@code Integer.class} instead of {@code int.class} to distinguish NULL from a stored zero.
     * An empty result set produces an empty list for either target type.</p>
     *
     * <p>Single-value conversion is applied independently to each row, including rows decoded by a custom codec.
     * An earlier value that already has the requested type does not change how later values or {@code NULL}s are mapped.</p>
     *
     * <p>For raw-row targets, the list returned by {@link ResultSet#all()} is returned unchanged. The driver's own result sets
     * return their immutable empty list ({@code Collections.emptyList()}) when no row remains, and otherwise a new mutable list of
     * the remaining rows; the result set into which the {@link AsyncCassandraExecutor} wraps each {@code AsyncResultSet} before
     * passing it here returns a new mutable list, also when empty.
     * Other targets are mapped as pages are consumed, without first collecting the driver rows (into a new mutable list, also when
     * empty).
     * If mapping a row fails, that row has been consumed, but later rows are not drained.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, email FROM users");
     *
     * // Convert to entity list
     * List<User> users = CassandraExecutor.toList(resultSet, User.class); // one User per row
     *
     * // Convert to map list (a ResultSet is single-pass, so re-execute rather than reuse 'resultSet')
     * ResultSet resultSet2 = session.execute("SELECT id, name, email FROM users");
     * List<Map> userMaps = CassandraExecutor.toList(resultSet2, Map.class); // one Map<String,Object> per row
     *
     * // Convert single column to value list
     * ResultSet names = session.execute("SELECT name FROM users");
     * List<String> nameList = CassandraExecutor.toList(names, String.class); // one String per row
     *
     * // Single-value type but multiple columns selected -> error
     * ResultSet multi = session.execute("SELECT id, name FROM users");
     * CassandraExecutor.toList(multi, String.class); // throws IllegalArgumentException (more than one column)
     *
     * // Edge case: a null result set throws IllegalArgumentException
     * CassandraExecutor.toList((ResultSet) null, User.class); // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the type of objects in the returned list
     * @param resultSet the Cassandra ResultSet to convert
     * @param targetClass the target type each row is converted to (entity class, {@code Map.class},
     *        {@code Row.class}, an object array class, a collection class, or a basic single-value type, including a primitive
     *        array class); must not be {@code null}
     * @return a List containing all rows converted to the specified type
     * @throws IllegalArgumentException if {@code resultSet} or {@code targetClass} is {@code null}, if {@code targetClass} is a single-value
     *         type but the result set does not have exactly one column, or if a map or collection {@code targetClass} rejects a column value
     *         (a {@code NULL} column in a {@code ConcurrentHashMap} or an {@code ArrayBlockingQueue}, or values a {@code TreeSet} cannot
     *         compare, for example)
     * @throws RuntimeException if the driver fails to fetch a remaining result page, a column value cannot be converted
     *         to the requested Java type, a bean property cannot be read or written, or a bean cannot be created (see
     *         {@link #toEntity(Row, Class)})
     */
    public static <T> List<T> toList(final ResultSet resultSet, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(resultSet, cs.resultSet);
        N.checkArgNotNull(targetClass, cs.targetClass);

        if (targetClass.isAssignableFrom(Row.class)) {
            return (List<T>) resultSet.all();
        }

        final ColumnDefinitions columnDefinitions = resultSet.getColumnDefinitions();
        final Function<? super Row, ? extends T> mapper = createRowMapper(targetClass, columnDefinitions);
        // Only a sizing hint: a faulty ResultSet reporting a negative count must not fail the conversion.
        final List<T> resultList = new ArrayList<>(Math.max(0, resultSet.getAvailableWithoutFetching()));

        // Avoid an intermediate all-rows list, which retains every page while the mapped result grows.
        for (final Row row : resultSet) {
            resultList.add(mapper.apply(row));
        }

        return resultList;
    }

    /**
     * Converts a single Cassandra Row to an entity object.
     *
     * <p>This method maps column values from a Cassandra Row to properties of the specified
     * entity class. The mapping is performed by matching column names to entity property names,
     * with support for nested property paths and automatic type conversion.</p>
     *
     * <p>The method handles:</p>
     * <ul>
     * <li><strong>Direct mapping:</strong> Column names matching property names exactly</li>
     * <li><strong>Name variants:</strong> a column name also matches a property case-insensitively or in its snake_case
     *     form (e.g., {@code first_name} to {@code firstName}), as the bean metadata resolves it, or by the property's
     *     declared {@code @Column} name (see {@link QueryUtil#columnToPropNameMap(Class)}); no executor naming policy is
     *     involved, since this method is static</li>
     * <li><strong>Nested properties:</strong> Dot-notation property paths (e.g., {@code "address.city"}) when no direct
     *     property is found; the value is converted for the path's last property as a top-level column value is, and a
     *     path that does not resolve, or whose last property is read-only, is ignored. A missing intermediate bean is created
     *     through its no-argument constructor and assigned first, and the value is written into the instance its owner then
     *     holds (the created one when the getter returns a new copy on every read), so a setter that stores a copy of its
     *     argument keeps the value. A path through a collection property is left whole to the dependency's path setter, which
     *     writes into the first element of the collection, or into a new bean it adds when the collection is missing or empty;
     *     in a builder-based target bean it reads the first property of the path from the builder and fails the row with
     *     {@link ClassCastException}</li>
     * <li><strong>Type conversion:</strong> Automatic conversion between compatible types (see the class documentation for
     *     the {@code timestamp}, {@code date}, {@code inet} and {@code blob} rules; a {@code blob} read into a {@code String}
     *     property is the base64 text of its bytes, one read into a property declared as a collection of an element type is that
     *     collection of the blob converted to the element type, one read into an {@code Optional}, {@code Nullable} or
     *     {@code Holder} property is that wrapper of the blob converted to its element type (an {@code Optional<ByteBuffer>} the
     *     buffer, a {@code Nullable<byte[]>} its bytes), and one read into a number, date/time, {@code UUID} or other property
     *     without a blob form, including an array property whose element type is not a {@code ByteBuffer} supertype, such as
     *     {@code String[]} (unlike a {@code List<String>}), fails
     *     the row with {@link IllegalArgumentException}), for top-level and nested properties alike. A collection or map column read
     *     into a property declared as a parameterized collection or map (for example {@code List<byte[]>} or
     *     {@code Map<String, String>}) or as an object array has each element, key and value converted by the same rules for the
     *     declared element type, nested containers included (a {@code list<timestamp>} into a {@code List<LocalDateTime>}, a
     *     {@code set<inet>} into a {@code Set<String>}); the driver's collection is set unchanged when every element already has
     *     its declared type, and otherwise a new one of the declared kind holding the converted elements in the driver's order.
     *     A {@code vector} column (a {@link CqlVector}) is read element by element the same way, as a {@code list} column is (a
     *     {@code vector<float, 3>} into a {@code List<Float>}, {@code Float[]} or {@code Optional<List<Float>>}, and into a
     *     primitive array such as {@code int[]} as the list of its elements is converted), and into a text property as its text
     *     ({@code [1.5, 2.0, 3.25]}). A {@code map} read into a collection or object array of text or of maps is its only element,
     *     the map's text or the map converted to the element type.
     *     A single (non-collection) column other than a text, UDT or tuple one read into such a collection or object-array
     *     property is its only element, converted by the same rules (a {@code timestamp} into a {@code LocalDateTime[]} or
     *     {@code List<LocalDateTime>}, a {@code date} into a {@code LocalDateTime[]}, an {@code int} into a {@code List<String>});
     *     a text column is parsed as the container's text form. An element that cannot be converted fails the row as a
     *     top-level value would</li>
     * <li><strong>UDT and tuple values</strong> (a column, a UDT field or a collection element the driver decodes as a
     *     {@link UdtValue} or {@link TupleValue}): kept for a property of their own class or {@code Object}; otherwise a UDT read
     *     into a map property is its field map (field name to field value, in field order, each value converted to the map's value
     *     type), one read into a bean property is that bean, read as a {@link UDTCodec} for the bean class reads it, a UDT or
     *     tuple read into a {@code String} property is its CQL text, and one read into a parameterized collection or object-array
     *     property is the only element, converted by these rules ({@code List<Addr>}, {@code Map<String, Object>[]}); a tuple
     *     read into a map or bean property fails the row with {@code ParsingException} (it has no field names).
     *     {@link #extractData(ResultSet, Class)} converts them alike</li>
     * <li><strong>Null values:</strong> a {@code NULL} column sets the property to the default value of its type:
     *     {@code null} for a wrapper or other reference type, the primitive default for a primitive property (for example,
     *     {@code 0} for an {@code int}), and an empty value for an {@code Optional}-like property</li>
     * <li><strong>Read-only properties:</strong> a column matching a property that cannot be written (for example a
     *     getter-only property) is skipped, whatever its {@code @JsonXmlField} direction</li>
     * </ul>
     *
     * <p>A UDT column of a type with a registered {@link UDTCodec} is decoded by that codec to its Java class; an unregistered
     * one is a {@link UdtValue}, converted to the property's type as above.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, email FROM users WHERE id = ?", userId);
     * Row row = resultSet.one();
     *
     * if (row != null) {
     *     User user = CassandraExecutor.toEntity(row, User.class); // returns a populated User (never null for a non-null row)
     *     System.out.println("User: " + user.getName());
     * }
     *
     * // For nested properties (if supported by entity structure)
     * // Column 'address.street' maps to user.getAddress().setStreet(value)
     *
     * // Edge case: a null row throws IllegalArgumentException
     * CassandraExecutor.toEntity((Row) null, User.class); // throws IllegalArgumentException
     *
     * // Edge case: a null entity class is rejected as an illegal argument
     * CassandraExecutor.toEntity(row, (Class<User>) null); // throws IllegalArgumentException ('entityClass' cannot be null)
     * }</pre>
     *
     * @param <T> the type of the entity to create
     * @param row the Cassandra Row containing the data
     * @param entityClass the target entity class with getter/setter methods (must not be {@code null})
     * @return a new instance of the entity class populated with row data
     * @throws IllegalArgumentException if {@code row} or {@code entityClass} is {@code null}, or {@code entityClass} is not a bean class (it has no property
     *         getter/setter methods or public fields, or it is a {@code Map} type, including an {@code @Entity}-annotated {@code Map} subclass;
     *         use {@link #toMap(Row, IntFunction)} for a map)
     * @throws RuntimeException if a column value cannot be converted to the requested Java type or a bean property cannot be read or written,
     *         or the entity cannot be created: an {@link UnsupportedOperationException} for a class with neither a no-argument constructor, a
     *         builder, nor a constructor taking all its properties, and an {@link IllegalArgumentException} for a dotted column whose
     *         intermediate property is unset and of a class without a no-argument constructor (such as a record)
     */
    public static <T> T toEntity(final Row row, final Class<T> entityClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(row, cs.row);
        N.checkArgNotNull(entityClass, cs.entityClass);

        if (Map.class.isAssignableFrom(entityClass)) {
            // WHY: Beans.isBeanClass (and so ParserUtil.getBeanInfo) also accepts an @Entity-annotated Map subclass, which is then built as
            // an immutable bean of its Map accessors (keySet, size, ...) and failed with a misleading UnsupportedOperationException ("No all
            // arguments constructor found"); getBeanInfo rejects a plain Map type (HashMap) with IllegalArgumentException. Reject every Map
            // type alike, as the DynamoDB and MongoDB toEntity do. The row readers (toList, findFirst, ...) fill a Map row type instead.
            throw new IllegalArgumentException("Not a bean class: " + ClassUtil.getCanonicalClassName(entityClass)
                    + " - a Map type is not an entity; use toMap(Row, IntFunction) to copy a Row into a Map");
        }

        final ColumnDefinitions columnDefinitions = row.getColumnDefinitions();
        final int columnCount = columnDefinitions.size();

        final Map<String, String> column2FieldNameMap = QueryUtil.columnToPropNameMap(entityClass);
        final BeanInfo entityInfo = ParserUtil.getBeanInfo(entityClass);
        final Object entity = entityInfo.createBeanResult();
        final Map<PropInfo, Object> builderIntermediates = newBuilderIntermediates(entityInfo, entity);
        PropInfo propInfo = null;
        String propName = null;
        Object propValue = null;
        Class<?> parameterType = null;
        String fieldName = null;

        for (int i = 0; i < columnCount; i++) {
            propName = columnDefinitions.get(i).getName().asInternal();
            propValue = row.getObject(i);

            propInfo = entityInfo.getPropInfo(propName);

            if (propInfo == null && (fieldName = column2FieldNameMap.get(propName)) != null) {
                propName = fieldName;
                propInfo = entityInfo.getPropInfo(propName);
            }

            if (propInfo == null) {
                if (propName.indexOf(SK._PERIOD) > 0) { //NOSONAR
                    final List<PropInfo> chain = entityInfo.getPropInfoChain(propName);
                    final Object nestedValue = toNestedPropValue(chain, propValue);
                    final PropInfo leaf = chain.isEmpty() ? null : chain.get(chain.size() - 1);
                    if (leaf == null || isReadOnlyProperty(leaf) || !setDottedPathValue(entity, chain, nestedValue, builderIntermediates)) {
                        entityInfo.setPropValue(entity, propName, nestedValue, true);
                    }
                }

                continue;
            }

            if (isReadOnlyProperty(propInfo)) {
                continue;
            }

            parameterType = propInfo.clazz;

            if ((propValue == null || parameterType.isAssignableFrom(propValue.getClass())) || !(propValue instanceof Row)) {
                propInfo.setPropValue(entity, toPropValue(propInfo, propValue));
            } else {
                propInfo.setPropValue(entity, readRow(parameterType, (Row) propValue));
            }
        }

        return entityInfo.finishBeanResult(entity);
    }

    /**
     * Converts the value of a dotted (nested-path) column, which {@link BeanInfo#setPropValue(Object, String, Object, boolean)}
     * stores, as {@link #toPropValue(PropInfo, Object)} converts a top-level column value, for the (element) type of the path's last
     * property. A path that does not resolve (an empty {@code chain}), or whose last property is read-only, keeps the value
     * unchanged; the setter then ignores it, as before.
     * @throws RuntimeException if {@code value} cannot be converted to the last property's class
     */
    private static Object toNestedPropValue(final List<PropInfo> chain, final Object value) throws RuntimeException {
        // WHY: BeanInfo.setPropValue(path) stores the value through the last property's PropInfo.setPropValue, whose N.convert
        // conversion is the one toPropValue corrects for a top-level property, so a nested property got none of those
        // conversions: an inet column became "/127.0.0.1", a timestamp into a LocalDate or a date into a LocalDateTime threw
        // DateTimeParseException, and a BLOB into a byte[] became null. The read-only check is the setter's own (it skips such a
        // property without converting), so a value it ignores is not converted, and cannot fail, here either.
        if (chain.isEmpty()) {
            return value;
        }

        final PropInfo leaf = chain.get(chain.size() - 1);

        return isReadOnlyProperty(leaf) ? value : toPropValue(leaf, value);
    }

    // A getter-only (computed) property, e.g. one inherited from an @Entity superclass (abacus-common 8.1.0), is in
    // propInfoList, so generated INSERT/SELECT statements (and UDT serialization) include its column; but
    // PropInfo.setPropValue throws UnsupportedOperationException for it, which failed the whole row on read. Its value is
    // skipped on read, as the JSON parser does. Since abacus-common 8.2.1 a read-only property may also have a backing field
    // (an @AccessFieldByMethod field without a setter), so the public isReadOnlyProperty flag is tested rather than
    // field == null. WHY no direction test: an explicit DESERIALIZE_ONLY (declarable only on an @AccessFieldByMethod field
    // without a setter) cannot make the property writable; setPropValue still throws, which failed the whole row. A read-only
    // property is skipped whatever its direction, as by the HBase, DynamoDB and MongoDB executors.
    private static boolean isReadOnlyProperty(final PropInfo propInfo) {
        return propInfo.isReadOnlyProperty;
    }

    /**
     * Converts a Cassandra Row to a Map with column names as keys.
     *
     * <p>This method extracts all column values from a Cassandra Row and creates
     * a Map where the keys are column names and the values are the corresponding
     * column values. Nested Row objects are recursively converted to Maps.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, email, address FROM users WHERE id = ?", userId);
     * Row row = resultSet.one();
     *
     * if (row != null) {
     *     Map<String, Object> userMap = CassandraExecutor.toMap(row); // returns a HashMap of column name -> value (column order NOT preserved)
     *     System.out.println("User ID: " + userMap.get("id"));
     *     System.out.println("Name: " + userMap.get("name"));
     *
     *     // Only nested Row values are recursively converted to nested Maps
     *     // (a UDT column surfaces as a UdtValue and is kept as-is).
     * }
     *
     * CassandraExecutor.toMap((Row) null); // throws IllegalArgumentException (null row)
     * }</pre>
     *
     * @param row the Cassandra Row to convert
     * @return a Map containing all column names and values from the row
     * @throws IllegalArgumentException if {@code row} is {@code null}
     * @throws RuntimeException if reading the row metadata or decoding a column value fails
     */
    public static Map<String, Object> toMap(final Row row) throws IllegalArgumentException, RuntimeException {
        return toMap(row, IntFunctions.ofMap());
    }

    /**
     * Converts a Cassandra Row to a Map using a custom Map supplier.
     *
     * <p>This method is similar to {@link #toMap(Row)} but allows you to specify
     * the type of Map implementation to use. This is useful when you need specific
     * Map characteristics like ordering (LinkedHashMap) or concurrent access (ConcurrentHashMap, which rejects a {@code NULL}
     * column with {@link IllegalArgumentException}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, email FROM users WHERE id = ?", userId);
     * Row row = resultSet.one();
     *
     * if (row != null) {
     *     // Use LinkedHashMap to preserve column order
     *     Map<String, Object> orderedMap = CassandraExecutor.toMap(row, size -> new LinkedHashMap<>()); // column order preserved
     *
     *     // Use TreeMap for sorted keys
     *     Map<String, Object> sortedMap = CassandraExecutor.toMap(row, size -> new TreeMap<>());        // keys sorted
     *
     *     // Use specific initial capacity
     *     Map<String, Object> sizedMap = CassandraExecutor.toMap(row, HashMap::new);                    // HashMap sized to column count
     * }
     *
     * CassandraExecutor.toMap((Row) null, size -> new HashMap<>()); // throws IllegalArgumentException (null row)
     * }</pre>
     *
     * @param row the Cassandra Row to convert
     * @param supplier a function that creates a new Map instance with the specified initial capacity
     * @return a Map of the specified type containing all column names and values from the row
     * @throws IllegalArgumentException if {@code row} or {@code supplier} is {@code null}, or the supplied map rejects a column entry
     *         (a {@code NULL} column in a {@code ConcurrentHashMap} or {@code Hashtable}, for example), with the map's exception as the cause
     * @throws RuntimeException if reading the row metadata, creating a map with {@code supplier}, decoding a column value,
     *         or adding a column entry to the supplied map fails
     * @throws NullPointerException if {@code supplier} returns {@code null} for a nonempty row
     */
    public static Map<String, Object> toMap(final Row row, final IntFunction<? extends Map<String, Object>> supplier)
            throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(row, cs.row);
        N.checkArgNotNull(supplier, cs.supplier);

        final ColumnDefinitions columnDefinitions = row.getColumnDefinitions();
        final int columnCount = columnDefinitions.size();
        final Map<String, Object> map = supplier.apply(columnCount);

        String propName = null;
        Object propValue = null;

        for (int i = 0; i < columnCount; i++) {
            propName = columnDefinitions.get(i).getName().asInternal();
            propValue = row.getObject(i);

            if (propValue instanceof Row) {
                putRowValue(map, "Column", propName, toMap((Row) propValue, supplier));
            } else {
                putRowValue(map, "Column", propName, propValue);
            }
        }

        return map;
    }

    /**
     * Converts a driver-decoded (or caller-supplied bind) value to {@code targetClass}. The BLOB mapping between
     * {@link ByteBuffer} and {@code byte[]} is handled here because {@code N.convert} does not support it: it
     * converts a {@code ByteBuffer} to {@code null} for {@code byte[]}, and a {@code byte[]} to a
     * {@code ByteBuffer} whose position already equals its limit (so the driver would encode an empty blob).
     * A {@code ByteBuffer} converted to {@code String} is the base64 text of its remaining bytes, its position unchanged
     * ({@code N.convert} encodes only the bytes before the position, so a blob read into a {@code String} became {@code ""}); so is
     * one converted to another type that a {@code String} is an instance of and the buffer is not (a {@link CharSequence} or
     * {@code Serializable}), and a {@code StringBuilder} or {@code StringBuffer} (a {@code CharSequence} type abacus builds from
     * text) receives that text as such. A {@code ByteBuffer} converted to {@code java.util.Optional}, an abacus {@code Optional} or
     * {@code Nullable}, or a {@code Holder} is that wrapper of the buffer itself, since a class declares no element type (a value
     * for a declared wrapper type, such as a bean property, is converted to its element type instead: see
     * {@link #toWrapperValue(Class, Type, Object)}). A {@code ByteBuffer} converted to any other type
     * that it is not an instance of is rejected with {@link IllegalArgumentException} ({@code N.convert} converted the empty text before
     * its position, into {@code null}, a primitive default or an empty value), except a collection type or an array type whose element
     * type the buffer is, which holds the buffer as its only element, and a type whose abacus {@code Type} is a class of the
     * application's own (not one in {@code com.landawn.abacus.type}, which also holds the {@code Type} that
     * {@code TypeFactory.registerType} builds from to/from-string functions), which {@code N.convert} hands the buffer.
     * A {@link LocalTime} is converted to {@code java.sql.Time} here as well (keeping milliseconds), because
     * {@code N.convert} rejects one with a fractional second or on a whole minute. The {@code timestamp} mappings are decided
     * here too ({@code N.convert} rejects a {@code LocalDateTime} or {@code LocalDate} for an {@code Instant} and expresses an
     * {@code Instant} at offset UTC for the zoned targets; the others it converts alike): a {@link java.time.LocalDateTime} bound
     * to a {@code timestamp} column
     * (driver type {@link Instant}) is the instant of its wall-clock time in the JVM default time zone (the instant the driver 3
     * executor stores for the same value, and the one {@link CqlBuilder} inlines for a raw {@code LocalDateTime} literal), a
     * {@link java.time.ZonedDateTime} (any {@link java.time.chrono.ChronoZonedDateTime}) is its instant, a {@link LocalDate}
     * (bound to a {@code timestamp} column, or a {@code date} column read into an {@code Instant} target) is the start of that day in
     * the JVM default time zone (as the driver 3 executor stores it), and an {@code Instant}
     * read into a {@code LocalDateTime}, {@code ZonedDateTime} or {@link java.time.OffsetDateTime} target is that instant
     * expressed in the JVM default time zone ({@code N.convert} gave the zoned targets offset UTC, the accidental result of parsing
     * {@code Instant.toString()}; the driver 3 executor and abacus-common's own {@code Date} conversions use the default zone).
     * An {@link InetAddress} converted to {@code String}, or to another text target (see {@link #isTextTarget(Class, Object)}: a
     * {@code CharSequence} or {@code Comparable}, a {@code StringBuilder} or {@code StringBuffer}), is its
     * {@link InetAddress#getHostAddress() host address} ({@code N.convert} renders {@code InetAddress.toString()}, for example
     * {@code "/127.0.0.1"}). Text (a {@code String}, {@code StringBuilder} or {@code StringBuffer}) converted to a
     * {@code ByteBuffer} is base64, decoded into a buffer positioned at 0 ({@code N.convert} leaves the buffer at its limit, with
     * nothing remaining).
     * Every other conversion is delegated to {@code N.convert}.
     * @throws IllegalArgumentException if {@code value} is a {@code ByteBuffer} and {@code targetClass} has no blob form (see above)
     * @throws RuntimeException if {@code value} cannot be converted to {@code targetClass}
     */
    @SuppressWarnings("unchecked")
    static <T> T convertValue(final Object value, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        if (targetClass == byte[].class && value instanceof final ByteBuffer byteBuffer) {
            return (T) remainingBytes(byteBuffer);
        } else if (targetClass == ByteBuffer.class && value instanceof final byte[] bytes) {
            return (T) ByteBuffer.wrap(bytes);
        } else if (targetClass == ByteBuffer.class && value instanceof final CharSequence chars && isBlobTextClass(value.getClass())) {
            // WHY: N.convert(text, ByteBuffer.class) base64-decodes the text into a buffer positioned at its limit, so a text column
            // read into a ByteBuffer target or property (the base64 text a ByteBuffer bound to a text column is stored as) came back
            // with nothing remaining, and bound to a blob column it wrote an empty blob. Decode into a buffer positioned at 0, as
            // toBindValue decodes text for a blob column; text that is not base64 fails with IllegalArgumentException as before.
            return (T) ByteBuffer.wrap(Strings.base64Decode(chars.toString()));
        } else if (targetClass == String.class && value instanceof final ByteBuffer byteBuffer) {
            // WHY: N.convert(ByteBuffer, String.class) base64-encodes only the bytes before the position, and a driver-decoded blob
            // is positioned at 0, so a blob read into a String target or property became "". Encode the remaining bytes (the blob's
            // content, as for a byte[] target above) through a duplicate, leaving the caller's buffer untouched; base64 is the text
            // form a String bound to a blob column is decoded from (see toBindValue).
            return (T) Strings.base64Encode(remainingBytes(byteBuffer));
        } else if (value instanceof final ByteBuffer byteBuffer && !targetClass.isInstance(byteBuffer) && !Collection.class.isAssignableFrom(targetClass)
                && !(targetClass.isArray() && targetClass.getComponentType().isInstance(byteBuffer)) && isBuiltinType(targetClass)) {
            // WHY: N.convert converts any other target from the buffer's text, the base64 of the bytes BEFORE its position: "" for a blob
            // the driver decodes (positioned at 0). That empty text became null for a number, date/time, UUID, Map or String[] target,
            // the primitive default (0) for a primitive one and "" or Optional.of("") for a CharSequence or Optional-like one, so a blob
            // read into such a target or bean property was silently lost, and a ByteBuffer bound to an int, bigint, timestamp, uuid, map,
            // ... column was bound as NULL (a null was written). A target that String satisfies (CharSequence, Serializable, ...) gets the
            // base64 text, as a String target does above; a StringBuilder or StringBuffer gets it too, and an Optional-like wrapper holds
            // the converted blob (both below). Any other target has no blob form and is rejected: a read fails, and toBindValue keeps the
            // original buffer, which the driver rejects (CodecNotFoundException) as it does without conversion. A collection or array
            // target that holds the buffer as its single element (N.convert wraps it) is unchanged, and so is a class whose abacus Type
            // is a class of the application's own (registered with TypeFactory.registerType), which may build its value from the buffer
            // itself; a Type that registerType builds from to/from-string functions converts from the empty text and is rejected.
            if (targetClass.isAssignableFrom(String.class)) {
                return (T) Strings.base64Encode(remainingBytes(byteBuffer));
            } else if (CharSequence.class.isAssignableFrom(targetClass) && N.typeOf(targetClass).isCharSequence()) {
                // WHY: a StringBuilder or StringBuffer is a CharSequence too, but no String is one, so the rule above rejected it
                // (earlier versions: an empty one). It gets the base64 text as that type, which abacus builds from text; a CharSequence class abacus
                // does not build from text (a CharBuffer: N.convert fails, "Conversion returned java.lang.String") is rejected below.
                return N.convert(Strings.base64Encode(remainingBytes(byteBuffer)), targetClass);
            } else if (isObjectWrapperClass(targetClass)) {
                // WHY: a wrapper bound to a blob column binds its content (toBindValue), so a blob reads back into one; see
                // toWrapperValue. A class declares no element type (a single-value Optional.class target), so the wrapper holds the
                // buffer itself, as an Object target does.
                return (T) toWrapperValue(targetClass, null, byteBuffer);
            }

            throw new IllegalArgumentException(
                    "Cannot convert a blob (ByteBuffer of " + byteBuffer.remaining() + " bytes) to " + ClassUtil.getCanonicalClassName(targetClass)
                            + ": that type has no blob form (a blob reads, for example, as byte[], ByteBuffer or its base64 text, alone or in a"
                            + " collection or an Optional, Nullable or Holder)");
        } else if (targetClass == java.sql.Time.class && value instanceof final LocalTime localTime) {
            return (T) fromTimeOfDay(localTime, targetClass);
        } else if (targetClass == Instant.class && value instanceof final java.time.LocalDateTime localDateTime) {
            // WHY: N.convert(LocalDateTime, Instant.class) parses the zone-less toString() as an Instant and throws
            // DateTimeParseException, which the bind loop does not catch, so a LocalDateTime bound to a timestamp column failed.
            // Read in the JVM default zone: the instant the driver 3 executor stores for it (N.convert(localDateTime, Date.class))
            // and the one CqlBuilder inlines for a raw LocalDateTime literal.
            return (T) localDateTime.atZone(java.time.ZoneId.systemDefault()).toInstant();
        } else if (targetClass == Instant.class && value instanceof final java.time.chrono.ChronoZonedDateTime<?> zonedDateTime) {
            // A zoned date-time already denotes an instant, so it is taken from the value itself, for every chronology, without
            // going through its "[region]"-suffixed text. (N.convert returns the same instant for a java.time.ZonedDateTime, as it
            // does for an OffsetDateTime, which converts through it.)
            return (T) zonedDateTime.toInstant();
        } else if (targetClass == Instant.class && value instanceof final LocalDate localDate) {
            // WHY: N.convert(LocalDate, Instant.class) parses the date-only toString() as an Instant and throws DateTimeParseException,
            // which the bind loop does not catch, so a LocalDate bound to a timestamp column failed (and a date column could not be
            // read into an Instant). The start of that day in the JVM default zone: the instant the driver 3 executor stores for it
            // (N.convert(localDate, Date.class)), a LocalDateTime at midnight binds, and a Date target of a date column receives.
            return (T) localDate.atStartOfDay(java.time.ZoneId.systemDefault()).toInstant();
        } else if (value instanceof final InetAddress inetAddress && isTextTarget(targetClass, inetAddress)) {
            // WHY: N.convert renders InetAddress.toString(), "hostname/address" ("/127.0.0.1" for an inet value the driver decodes),
            // which is not an address literal (Cassandra rejects it for an inet column). The host address is the value's text form,
            // the one CqlBuilder renders for an inet literal.
            // WHY: for every text target, not only String: a CharSequence or Comparable target or property, and a StringBuilder or
            // StringBuffer one, still received "/127.0.0.1" (the blob rule above already covers exactly these targets).
            final String hostAddress = inetAddress.getHostAddress();

            return targetClass.isAssignableFrom(String.class) ? (T) hostAddress : N.convert(hostAddress, targetClass);
        } else if (targetClass == java.time.LocalDateTime.class && value instanceof final Instant instant) {
            // The zone rule of a timestamp read into a LocalDateTime target or bean property, stated here with the other java.time
            // targets below: the JVM default zone, as the driver 3 executor reads a timestamp (a Date) into a LocalDateTime.
            // (N.convert(Instant, LocalDateTime.class) gives the same date-time.)
            return (T) java.time.LocalDateTime.ofInstant(instant, java.time.ZoneId.systemDefault());
        } else if (targetClass == java.time.ZonedDateTime.class && value instanceof final Instant instant) {
            // WHY: N.convert(Instant, ZonedDateTime.class) parses Instant.toString() and so yielded the accidental offset UTC ("Z").
            // The instant is preserved either way; one rule for every java.time target: zone-less and zoned targets are expressed in
            // the JVM default zone, consistent with the LocalDateTime read above, with the driver 3 executor (N.convert(Date,
            // ZonedDateTime.class) uses the default zone) and with abacus-common's own Date conversions. Callers wanting UTC use
            // withZoneSameInstant(ZoneOffset.UTC).
            return (T) instant.atZone(java.time.ZoneId.systemDefault());
        } else if (targetClass == java.time.OffsetDateTime.class && value instanceof final Instant instant) {
            // WHY: same as the ZonedDateTime branch; N.convert gave offset UTC rather than the JVM default zone's offset.
            return (T) java.time.OffsetDateTime.ofInstant(instant, java.time.ZoneId.systemDefault());
        }

        return N.convert(value, targetClass);
    }

    private static final Object NOT_A_WRAPPER = new Object();

    // The content of a value wrapper: java.util.Optional, OptionalInt, OptionalLong or OptionalDouble, abacus u.Optional, u.Nullable,
    // u.OptionalBoolean/Char/Byte/Short/Int/Long/Float/Double or Holder; null when it is empty (a Nullable or Holder of null included).
    // NOT_A_WRAPPER for any other value.
    private static Object wrappedValue(final Object value) {
        if (value instanceof final java.util.Optional<?> optional) {
            return optional.orElse(null);
        } else if (value instanceof final java.util.OptionalInt optional) {
            return optional.isPresent() ? (Object) optional.getAsInt() : null;
        } else if (value instanceof final java.util.OptionalLong optional) {
            return optional.isPresent() ? (Object) optional.getAsLong() : null;
        } else if (value instanceof final java.util.OptionalDouble optional) {
            return optional.isPresent() ? (Object) optional.getAsDouble() : null;
        } else if (value instanceof final Optional<?> optional) {
            return optional.orElseNull();
        } else if (value instanceof final Nullable<?> nullable) {
            return nullable.orElseNull();
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalBoolean optional) {
            return optional.isPresent() ? (Object) optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalChar optional) {
            return optional.isPresent() ? (Object) optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalByte optional) {
            return optional.isPresent() ? (Object) optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalShort optional) {
            return optional.isPresent() ? (Object) optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalInt optional) {
            return optional.isPresent() ? (Object) optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalLong optional) {
            return optional.isPresent() ? (Object) optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalFloat optional) {
            return optional.isPresent() ? (Object) optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.u.OptionalDouble optional) {
            return optional.isPresent() ? (Object) optional.get() : null;
        } else if (value instanceof final com.landawn.abacus.util.Holder<?> holder) {
            return holder.value();
        }

        return NOT_A_WRAPPER;
    }

    // Whether cls is a value wrapper of an object: java.util.Optional, u.Optional, u.Nullable or Holder. A non-null column, field or
    // element value read into one (a bean property, an element type, extractData's column type; a blob for a single-value target
    // too) is converted to the wrapper's declared element type and wrapped (toWrapperValue). A primitive wrapper (OptionalInt,
    // u.OptionalLong, ...) is not: it is converted by decodeValue like any other class (and a blob has no primitive form).
    private static boolean isObjectWrapperClass(final Class<?> cls) {
        return cls == java.util.Optional.class || cls == Optional.class || cls == Nullable.class || cls == com.landawn.abacus.util.Holder.class;
    }

    // The declared type of the property that getter reads on beanClass (extractData): the property's type as toEntity converts it
    // (PropInfo.type) when that is of the getter's class, else the getter's generic return type.
    private static Type<?> resolvedPropType(final Class<?> beanClass, final Method getter) {
        final PropInfo propInfo = ParserUtil.getBeanInfo(beanClass).getPropInfo(Beans.getPropNameByMethod(getter));

        return propInfo != null && propInfo.clazz == getter.getReturnType() ? propInfo.type
                : com.landawn.abacus.type.TypeFactory.getType(getter.getGenericReturnType());
    }

    /**
     * Returns {@code value} wrapped in {@code wrapperClass} ({@code java.util.Optional}, abacus {@code Optional} or {@code Nullable},
     * or {@code Holder}), converting {@code value} to {@code elementType} via {@link #toElementValue(Type, Object)} when an element
     * type is declared.
     * @throws IllegalArgumentException if {@code value} is a blob and {@code elementType} has no blob form (an {@code Optional<Long>})
     * @throws RuntimeException if {@code value} cannot be converted to {@code elementType}
     */
    private static Object toWrapperValue(final Class<?> wrapperClass, final Type<?> elementType, final Object value)
            throws IllegalArgumentException, RuntimeException {
        final Object element = elementType == null ? value : toElementValue(elementType, value);

        if (wrapperClass == java.util.Optional.class) {
            return java.util.Optional.ofNullable(element);
        } else if (wrapperClass == Optional.class) {
            return Optional.ofNullable(element);
        } else if (wrapperClass == Nullable.class) {
            return Nullable.of(element);
        }

        return com.landawn.abacus.util.Holder.of(element);
    }

    // Whether abacus converts a value to targetClass with one of its own Type implementations (package com.landawn.abacus.type), not
    // with a Type class the application registered (TypeFactory.registerType), whose valueOf(Object) may accept the value as it is.
    // The Type that registerType builds from to/from-string functions is an anonymous class of TypeFactory, which converts a value
    // from its text only (AbstractType.valueOf(Object)), so it counts as an abacus one.
    private static boolean isBuiltinType(final Class<?> targetClass) {
        return N.typeOf(targetClass).getClass().getName().startsWith("com.landawn.abacus.type.");
    }

    // Whether a value of cls is text for a blob: a String, or a CharSequence class abacus builds from text (a StringBuilder or
    // StringBuffer). A blob reads into such a target as its base64 text (convertValue), so a value of it binds back by decoding its
    // text (toBindValue, UDT field writes); another CharSequence class (a CharBuffer) has no blob form either way.
    private static boolean isBlobTextClass(final Class<?> cls) {
        return cls == String.class || (CharSequence.class.isAssignableFrom(cls) && N.typeOf(cls).isCharSequence());
    }

    // Whether cls is a class abacus refuses to register a converter for (N.registerConverter): a primitive or an array of one, a class
    // of a JDK module, or a class in a java.*, javax.* or com.landawn.abacus.* package (abacus-common's package-private
    // CommonUtil.isBuiltinClass). A value of any other class may have a converter registered, which N.convert applies first.
    private static boolean isBuiltinClass(final Class<?> cls) {
        Class<?> type = cls;

        while (type.isArray()) {
            type = type.getComponentType();
        }

        if (type.isPrimitive()) {
            return true;
        }

        final Module module = type.getModule();

        if (module.isNamed() && module.getLayer() == ModuleLayer.boot() && (module.getName().startsWith("java.") || module.getName().startsWith("jdk."))) {
            return true;
        }

        final String packageName = type.getPackageName();

        return packageName.startsWith("java.") || packageName.startsWith("javax.") || packageName.startsWith("com.landawn.abacus.");
    }

    // A copy of the buffer's remaining bytes (a blob's content); the buffer's position, limit and mark are unchanged.
    private static byte[] remainingBytes(final ByteBuffer byteBuffer) {
        final ByteBuffer duplicate = byteBuffer.duplicate();
        final byte[] bytes = new byte[duplicate.remaining()];
        duplicate.get(bytes);

        return bytes;
    }

    /**
     * Converts a bind value that the column's codec does not accept to the column's Java type {@code javaClass}, as
     * {@link #prepareStatement(String, Object...)} binds it; a value wrapper is unwrapped first (see
     * {@link #toParameterValue(Object, Class, DataType, ColumnDefinitions, Map, int)}). A {@code Collection} or an array other than
     * {@code byte[]} for a {@code vector} column is the {@link CqlVector} of its elements converted to the vector's element type
     * (see {@link #toVectorBindValue}), or, when they have no such form, is handled as any other value. For a {@code blob} (or
     * other custom-type) column,
     * text (a {@code String}, {@code StringBuilder} or {@code StringBuffer}; see {@link #isBlobTextClass(Class)}) is base64-decoded
     * into a buffer positioned at 0, a {@code byte[]} is wrapped, any other value of a JDK or abacus class for such a column is returned
     * unchanged (the driver rejects it), and a value of an application class is converted (a converter registered for its class with
     * {@code N.registerConverter} applies), but returned unchanged when the conversion yields a buffer with bytes before its position
     * and none after it, which has no content to bind ({@code N.convert}'s base64 decoding of the value's text without a converter; a
     * converter's empty buffer, at position 0, is returned as an empty blob). Any other value is
     * converted by {@link #convertValue(Object, Class)}; a value that conversion rejects
     * with {@link ClassCastException}, {@link IllegalArgumentException}, {@link ParsingException} (text that is not a JSON object for a
     * {@code map} column) or {@link java.time.DateTimeException} (text that is not a date or time for a {@code timestamp},
     * {@code date} or {@code time} column) is returned unchanged, so the driver reports it (a {@link CodecNotFoundException}); empty
     * text converts to {@code null} for those columns (bound as {@code NULL}), as a {@code timestamp} UDT field sets it (see
     * {@link #setUdtField}). A conversion that would change a number is rejected instead of bound: a number with a
     * fractional part (see {@link #isLossyNumberConversion(Object, Object)}) for an integer column ({@code tinyint},
     * {@code smallint}, {@code int}, {@code bigint}, {@code varint} or {@code counter}), a finite number beyond the range of a
     * {@code float} or {@code double} column, and a number for a {@code timestamp} column (epoch milliseconds) that is not a whole
     * number within the {@code long} range (see {@link #isLossyEpochMillis(Object, long)}), as a {@code timestamp} UDT field rejects it,
     * and likewise for a {@code date} or {@code time} column, whose number is read the same way (epoch milliseconds, in the JVM
     * default time zone). A value converted for a {@code date} column (a number, an {@code Instant}, a {@code Date}, text, ...) to a
     * day outside the range a CQL {@code date} holds ({@code -5877641-06-23} to {@code +5881580-07-11}: an {@code int} count of
     * days since the epoch, which the driver's codec would wrap) is rejected the same way; an {@code Instant} beyond the range of
     * a {@code LocalDate} itself ({@code Instant.MAX}) is one of the values the conversion rejects ({@code DateTimeException}), so
     * it is returned unchanged for the driver to report. (A {@code LocalDate} bound without
     * conversion never gets here; {@link #bind(PreparedStatement, Object...)} checks it, see {@link #checkDateRange}.)
     *
     * @throws IllegalArgumentException if the conversion would change a number or a day as described above, or text bound to a {@code blob}
     *         column is not valid base64; the message names the parameter, the value or problem, and the column's CQL type
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the conversion fails otherwise
     */
    private static Object toBindValue(final Object value, final Class<?> javaClass, final DataType colType, final ColumnDefinitions variables,
            final Map<Integer, String> namedParameters, final int index) throws IllegalArgumentException, ArithmeticException, RuntimeException {
        if (colType instanceof final com.datastax.oss.driver.api.core.type.VectorType vectorType && (value instanceof Collection || isNonByteArray(value))) {
            // WHY: a vector column's Java type is a CqlVector, which only the driver builds; a List<Float> (the form a vector column
            // is read into), a Float[] or a float[] bound to it was kept for the blob rule of its custom type and rejected by the
            // driver (CodecNotFoundException), so an entity read with such a property could not be written back. It is bound as
            // the vector of its elements, each converted to the element type as a value of a column of that type is.
            final Object vector = toVectorBindValue(value, vectorType, variables, namedParameters, index);

            if (vector != null) {
                return vector;
            }
        }

        if (javaClass == ByteBuffer.class && value instanceof final CharSequence chars && isBlobTextClass(value.getClass())) {
            // WHY: N.convert(String, ByteBuffer.class) base64-decodes the text but returns the buffer positioned at its limit, so the
            // driver bound an EMPTY blob; and text that is not base64 failed inside that conversion, was bound unchanged and surfaced
            // only as the driver's CodecNotFoundException. Decode into a buffer positioned at 0 (the text form a blob read into a
            // String has, see convertValue), and reject invalid text here, outside the keep-the-original fallback below. A
            // StringBuilder or StringBuffer is text the same way: a blob reads into one as its base64 text, so it binds back.
            final String text = chars.toString();

            try {
                return ByteBuffer.wrap(Strings.base64Decode(text));
            } catch (final IllegalArgumentException e) {
                throw new IllegalArgumentException("Cannot bind text to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                        + colType.asCql(false, true) + ": the text is not valid base64 (" + e.getMessage() + ")", e);
            }
        } else if (javaClass == ByteBuffer.class && !(value instanceof byte[]) && isBuiltinClass(value.getClass())) {
            // WHY: N.convert(value, ByteBuffer.class) base64-decodes the value's text (toString()) into a buffer positioned at its limit,
            // so a value whose text happens to be valid base64 (Boolean true, the number 1234) was bound as an EMPTY blob, while any
            // other value failed that conversion and was bound unchanged. Of the built-in classes only a byte[] (wrapped by
            // convertValue) and text (decoded above) have a blob form: bind any other one unchanged, so the driver rejects it
            // (CodecNotFoundException). A value of an application class still goes through convertValue: abacus applies a converter
            // registered for its class (N.registerConverter, which refuses built-in classes) before that text conversion.
            return value;
        }

        final Object converted;

        try {
            converted = convertValue(value, javaClass);
        } catch (final ClassCastException | IllegalArgumentException | ParsingException | java.time.DateTimeException e) {
            // Type conversion failed, keep original value. ParsingException: N.convert reads a value bound to a map column as JSON
            // text, and text that is not a JSON object (for example "abc") fails with it, not with IllegalArgumentException.
            // WHY: DateTimeException (DateTimeParseException) too: N.convert parses text for a timestamp, date or time column
            // (Instant, LocalDate, LocalTime), so "abc" or "  " failed the bind with DateTimeParseException instead of the
            // documented CodecNotFoundException, while a timestamp UDT field (setUdtField) already kept the value for the driver.
            if (logger.isDebugEnabled()) {
                logger.debug("Failed to convert parameter at index {} from {} to {}; keeping original value", index, value.getClass().getName(),
                        javaClass.getName(), e);
            }

            return value;
        }

        if (javaClass == ByteBuffer.class && converted instanceof final ByteBuffer buffer && buffer.position() > 0 && !buffer.hasRemaining()) {
            // WHY: an application value without a registered converter reaches N.convert's text conversion, which
            // base64-decodes its text into a buffer positioned at its limit (no remaining bytes), so a CqlDuration "1h", a Guava
            // UnsignedLong or a BSON ObjectId was bound as an EMPTY blob. A buffer with bytes before its position and none after it
            // has no blob content the driver would write (a converter's unflipped buffer looks the same): bind the value unchanged,
            // so the driver rejects it (CodecNotFoundException) as it does a JDK value without a blob form.
            return value;
        }

        // WHY: N.convert truncates a fractional number for an integer type (1.5 -> 1) and turns a finite number beyond the float or
        // double range into Infinity, so a value other than the one bound was silently stored (the driver's own codecs reject the
        // original value). Thrown here, outside the catch above, so the bind fails with this message rather than the original value
        // being bound and rejected as a CodecNotFoundException.
        // WHY: the same for a number bound to a timestamp column (javaClass Instant, epoch milliseconds), which N.convert reads
        // through longValue(): 1.5 was bound as 1 ms, NaN as the epoch, a double beyond the long range (or Infinity) as
        // Long.MIN/MAX_VALUE ms and a huge BigInteger or BigDecimal wrapped around. A timestamp UDT field (setUdtField) rejects the
        // same numbers.
        // WHY: N.convert reads a number bound to a date or time column (javaClass LocalDate or LocalTime) the same way, as epoch
        // milliseconds in the JVM default zone, so 1.5 was bound as the day or time of day of 1 ms (1969-12-31 or 16:00:00.001
        // west of UTC), and NaN or a number beyond the long range as that of the epoch or of a saturated or wrapped value.
        if (isLossyNumberConversion(value, converted) || (converted instanceof final Instant instant && isLossyEpochMillis(value, instant.toEpochMilli()))
                || ((converted instanceof LocalDate || converted instanceof LocalTime) && value instanceof final Number number
                        && isLossyEpochMillis(number, number.longValue()))) {
            throw new IllegalArgumentException(
                    "Cannot bind " + valueClassName(value) + " value " + value + " to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                            + colType.asCql(false, true) + " without changing it: it would be bound as " + converted);
        }

        // WHY: the driver's date codec writes a day as an int count of days since the epoch and casts a day outside the int range
        // to int, so a day converted from a whole number beyond it (Long.MAX_VALUE ms is +292278994-08-17), from an Instant or a
        // Date that far out, or from text such as "+9999999-01-01" was stored as another day (-1701532-04-06), silently.
        // A LocalDate bound as is (not converted here) is checked by bind (see checkDateRange).
        if (converted instanceof final LocalDate date && isOutOfDateRange(date)) {
            throw dateOutOfRange(value, date, true, describeParameter(variables, namedParameters, index), colType);
        }

        return converted;
    }

    /**
     * Returns {@code value}, a {@code Collection} or an array other than {@code byte[]} bound to a column of the vector type
     * {@code vectorType}, as the {@link CqlVector} of its elements, each converted by {@link #toBindValue} to the Java type of the
     * vector's element type (a {@code Float} for {@code vector<float, n>}); or {@code null} (the value is then bound as it is and the
     * driver rejects it) when the element type is a collection, UDT or tuple type, or an element is {@code null} or has no form for
     * the element type. The dimension is the driver's to check.
     *
     * @throws IllegalArgumentException if an element's conversion would change it (see {@link #toBindValue})
     * @throws ArithmeticException if an element is out of the range of an integer element type; the message names the parameter
     *         (for a vector field of a UDT, setUdtField names the field)
     */
    private static Object toVectorBindValue(final Object value, final com.datastax.oss.driver.api.core.type.VectorType vectorType,
            final ColumnDefinitions variables, final Map<Integer, String> namedParameters, final int index)
            throws IllegalArgumentException, ArithmeticException {
        final DataType elementType = vectorType.getElementType();
        final Class<?> elementClass = elementType == null ? null : protocolCodeDataType.get(elementType.getProtocolCode());

        if (elementClass == null || elementClass == List.class || elementClass == Set.class || elementClass == Map.class || elementClass == UdtValue.class
                || elementClass == TupleValue.class) {
            return null;
        }

        final List<Object> elements = value instanceof final Collection<?> collection ? new ArrayList<>(collection) : arrayElements(value);

        for (int i = 0, size = elements.size(); i < size; i++) {
            final Object element = elements.get(i);

            if (element == null) {
                return null;
            }

            final Object converted;

            try {
                converted = toBindValue(element, elementClass, elementType, variables, namedParameters, index);
            } catch (final ArithmeticException overflow) {
                if (variables == null && namedParameters == null) {
                    throw overflow; // a vector field of a UDT: setUdtField names the field
                }

                // WHY: the conversion's own exception ("int overflow: 9223372036854775807") named neither the parameter nor the
                // vector, where a lossy element's IllegalArgumentException names both. Same exception type, the original as cause.
                final ArithmeticException named = new ArithmeticException("Cannot bind " + valueClassName(value) + " value to "
                        + describeParameter(variables, namedParameters, index) + " of CQL type " + vectorType.asCql(false, true)
                        + ": an element is out of the range of " + elementType.asCql(false, true) + " (" + overflow.getMessage() + ")");
                named.initCause(overflow);
                throw named;
            }

            if (!elementClass.isInstance(converted)) {
                return null;
            }

            elements.set(i, converted);
        }

        return CqlVector.newInstance(elements);
    }

    // Whether cqlType is a vector, or a list, set or map holding one at any depth (a UDT or tuple is not walked: its fields are
    // set one by one, see setUdtField).
    /**
     * Whether {@code value}, a bind value of CQL type {@code cqlType}, has a {@code Collection} or array (not {@code byte[]}) where
     * the type has a {@code vector} (the value itself, or an element, key or value of a {@code list}, {@code set} or {@code map}, at
     * any depth): a value only {@link #toDriverVectorValue} makes the {@code CqlVector} the driver encodes.
     */
    private static boolean holdsNonDriverVector(final Object value, final DataType cqlType) {
        if (value == null) {
            return false;
        } else if (cqlType instanceof com.datastax.oss.driver.api.core.type.VectorType) {
            return value instanceof Collection || isNonByteArray(value);
        } else if (value instanceof final Collection<?> collection
                && (cqlType instanceof com.datastax.oss.driver.api.core.type.ListType || cqlType instanceof com.datastax.oss.driver.api.core.type.SetType)) {
            final DataType elementType = ((com.datastax.oss.driver.api.core.type.ContainerType) cqlType).getElementType();

            if (containsVector(elementType)) {
                for (final Object element : collection) {
                    if (holdsNonDriverVector(element, elementType)) {
                        return true;
                    }
                }
            }
        } else if (value instanceof final Map<?, ?> map && cqlType instanceof final com.datastax.oss.driver.api.core.type.MapType mapType
                && containsVector(cqlType)) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (holdsNonDriverVector(entry.getKey(), mapType.getKeyType()) || holdsNonDriverVector(entry.getValue(), mapType.getValueType())) {
                    return true;
                }
            }
        }

        return false;
    }

    private static boolean containsVector(final DataType cqlType) {
        if (cqlType instanceof com.datastax.oss.driver.api.core.type.VectorType) {
            return true;
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.ListType listType) {
            return containsVector(listType.getElementType());
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.SetType setType) {
            return containsVector(setType.getElementType());
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.MapType mapType) {
            return containsVector(mapType.getKeyType()) || containsVector(mapType.getValueType());
        }

        return false;
    }

    /**
     * Returns {@code value}, a bind value of CQL type {@code cqlType}, with each {@code Collection} or array (not {@code byte[]})
     * given where the type has a {@code vector} (the value itself, or an element, key or value of a {@code list}, {@code set} or
     * {@code map}, at any depth) as the {@link CqlVector} of its converted elements (see {@link #toVectorBindValue}); a collection or
     * map in which anything changed is a copy built by the kind of its CQL type (an {@code ArrayList} for a {@code list}, a
     * {@code LinkedHashSet} for a {@code set}, a {@code LinkedHashMap} for a {@code map}), any other value is returned unchanged.
     *
     * @throws IllegalArgumentException if an element's conversion would change it (see {@link #toBindValue}), or two keys of a map
     *         are written as the same key (a {@code UdtFieldValueException}), which would lose an entry
     * @throws ArithmeticException if an element is out of the range of an integer element type
     */
    private static Object toDriverVectorValue(final Object value, final DataType cqlType, final ColumnDefinitions variables,
            final Map<Integer, String> namedParameters, final int index) throws IllegalArgumentException, ArithmeticException {
        if (value == null || cqlType == null) {
            return value;
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.VectorType vectorType) {
            final Object vector = value instanceof Collection || isNonByteArray(value) ? toVectorBindValue(value, vectorType, variables, namedParameters, index)
                    : null;

            return vector == null ? value : vector;
        } else if (!containsVector(cqlType)) {
            return value;
        } else if (value instanceof final Collection<?> collection
                && (cqlType instanceof com.datastax.oss.driver.api.core.type.ListType || cqlType instanceof com.datastax.oss.driver.api.core.type.SetType)) {
            final DataType elementType = ((com.datastax.oss.driver.api.core.type.ContainerType) cqlType).getElementType();
            final List<Object> converted = new ArrayList<>(collection.size());
            boolean changed = false;

            for (final Object element : collection) {
                final Object driverElement = toDriverVectorValue(element, elementType, variables, namedParameters, index);
                changed |= driverElement != element;
                converted.add(driverElement);
            }

            return !changed ? value : cqlType instanceof com.datastax.oss.driver.api.core.type.SetType ? new LinkedHashSet<>(converted) : converted;
        } else if (value instanceof final Map<?, ?> map && cqlType instanceof final com.datastax.oss.driver.api.core.type.MapType mapType) {
            final Map<Object, Object> converted = N.newLinkedHashMap(map.size());
            Map<Object, Object> sourceKeys = null; // the given key of each converted key that differs from it
            boolean changed = false;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object driverKey = toDriverVectorValue(entry.getKey(), mapType.getKeyType(), variables, namedParameters, index);
                final Object driverValue = toDriverVectorValue(entry.getValue(), mapType.getValueType(), variables, namedParameters, index);
                changed |= driverKey != entry.getKey() || driverValue != entry.getValue();

                // Two keys written as the same vector (a List and an array of the same numbers) would keep only the last entry.
                if (converted.containsKey(driverKey)) {
                    throw duplicateMapKey(mapType, sourceKeys == null ? driverKey : sourceKeys.getOrDefault(driverKey, driverKey), entry.getKey(), driverKey);
                } else if (driverKey != entry.getKey()) {
                    (sourceKeys == null ? sourceKeys = new HashMap<>() : sourceKeys).put(driverKey, entry.getKey());
                }

                converted.put(driverKey, driverValue);
            }

            return changed ? converted : value;
        }

        return value;
    }

    // Whether the day is outside the range of a CQL date, an int count of days since the epoch (-5877641-06-23 to +5881580-07-11).
    private static boolean isOutOfDateRange(final LocalDate date) {
        final long epochDay = date.toEpochDay();

        return epochDay < Integer.MIN_VALUE || epochDay > Integer.MAX_VALUE;
    }

    // target: describeParameter's text for a parameter ("parameter 'day' (index 0)"), or "UDT field 'day' (index 0)" (a
    // UdtFieldValueException, which names the field's path and the parameter once passed up, see setUdtFieldNamed).
    private static IllegalArgumentException dateOutOfRange(final Object value, final LocalDate date, final boolean parameter, final String target,
            final DataType cqlType) {
        final String message = "Cannot " + (parameter ? "bind " : "set ") + valueClassName(value) + " value " + value + " to " + target + " of CQL type "
                + cqlType.asCql(false, true) + " without changing it: its day " + date + " is outside the range of a CQL date ("
                + LocalDate.ofEpochDay(Integer.MIN_VALUE) + " to " + LocalDate.ofEpochDay(Integer.MAX_VALUE) + ")";

        return parameter ? new IllegalArgumentException(message) : new UdtFieldValueException(message, null);
    }

    /**
     * Rejects a {@link LocalDate} outside the range of a CQL {@code date} that is about to be encoded as one: {@code value} itself
     * for a {@code date} type, and the elements, keys and values (at any depth) of a {@code Collection}, {@code CqlVector},
     * {@code Object[]} or {@code Map} for a {@code list}, {@code set}, {@code vector} or {@code map} type that holds a {@code date}. Any other value is ignored (a
     * {@code UdtValue} or {@code TupleValue} holds its fields already encoded).
     *
     * @param target the parameter or UDT field the value is for, as the message names it; asked only on failure
     * @throws IllegalArgumentException if such a day is out of range; the message names the target, the day and the CQL type
     */
    private static void checkDateRange(final DataType cqlType, final Object value, final DataType targetType, final boolean parameter,
            final java.util.function.Supplier<String> target) throws IllegalArgumentException {
        // WHY: the driver's date codec writes a day as an int count of days since the epoch and casts a day outside the int range
        // to int, so LocalDate.ofEpochDay(2147483648L) was stored (and read back) as epoch day -2147483648, silently. toBindValue
        // rejects such a day converted from another value, but a LocalDate is the column's own Java type and is bound without
        // conversion (bare, as a wrapper's content, as a UDT field, or as an element of a list, set or map of dates, which the
        // collection codecs encode with the same date codec), so the check was bypassed. No codec can store such a day in a CQL
        // date, so it is rejected whichever codec would encode it.
        if (value == null || cqlType == null) {
            return;
        } else if (isObjectWrapper(value)) {
            // WHY: a wrapper is normally unwrapped before it gets here, but one a registered codec accepts
            // (ExtraTypeCodecs.optionalOf(TypeCodecs.DATE)) is bound as is, and that codec encodes its content with the date codec.
            checkDateRange(cqlType, wrappedValue(value), targetType, parameter, target);
        } else if (value instanceof final LocalDate date) {
            if (cqlType.getProtocolCode() == ProtocolConstants.DataType.DATE && isOutOfDateRange(date)) {
                throw dateOutOfRange(value, date, parameter, target.get(), targetType);
            }
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.MapType mapType) {
            if (value instanceof final Map<?, ?> map && !map.isEmpty() && (containsDate(mapType.getKeyType()) || containsDate(mapType.getValueType()))) {
                for (final Map.Entry<?, ?> entry : map.entrySet()) {
                    checkDateRange(mapType.getKeyType(), entry.getKey(), targetType, parameter, target);
                    checkDateRange(mapType.getValueType(), entry.getValue(), targetType, parameter, target);
                }
            }
        } else if (cqlType instanceof com.datastax.oss.driver.api.core.type.ListType || cqlType instanceof com.datastax.oss.driver.api.core.type.SetType
                || cqlType instanceof com.datastax.oss.driver.api.core.type.VectorType) {
            // WHY a vector too: a vector<date, n> is encoded element by element with the same date codec, so a day outside the int
            // range was stored wrapped around (epoch day 2147483648 as -2147483648), as in a list of dates before the check.
            final DataType elementType = cqlType instanceof final com.datastax.oss.driver.api.core.type.ListType listType ? listType.getElementType()
                    : cqlType instanceof final com.datastax.oss.driver.api.core.type.SetType setType ? setType.getElementType()
                            : ((com.datastax.oss.driver.api.core.type.VectorType) cqlType).getElementType();

            if (value instanceof Collection || value instanceof CqlVector) {
                if (containsDate(elementType)) {
                    for (final Object element : (Iterable<?>) value) {
                        checkDateRange(elementType, element, targetType, parameter, target);
                    }
                }
            } else if (value instanceof final Object[] array && array.length > 0 && containsDate(elementType)) {
                // An array a registered codec encodes as the list (ExtraTypeCodecs.listToArrayOf(TypeCodecs.DATE)).
                for (final Object element : array) {
                    checkDateRange(elementType, element, targetType, parameter, target);
                }
            }
        }
    }

    // Whether value is a value wrapper that can hold a LocalDate or a container (see wrappedValue; the primitive optionals cannot).
    private static boolean isObjectWrapper(final Object value) {
        return value instanceof java.util.Optional || value instanceof Optional || value instanceof Nullable || value instanceof com.landawn.abacus.util.Holder;
    }

    // Whether value can be, or hold, a LocalDate that checkDateRange looks at.
    private static boolean mayHoldDate(final Object value) {
        return value instanceof LocalDate || value instanceof Collection || value instanceof Map || value instanceof Object[] || value instanceof CqlVector
                || isObjectWrapper(value);
    }

    // Whether cqlType is date or a list, set, map or vector type holding one at any depth (not inside a UDT or tuple: see
    // checkDateRange).
    private static boolean containsDate(final DataType cqlType) {
        if (cqlType instanceof final com.datastax.oss.driver.api.core.type.VectorType vectorType) {
            return containsDate(vectorType.getElementType());
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.ListType listType) {
            return containsDate(listType.getElementType());
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.SetType setType) {
            return containsDate(setType.getElementType());
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.MapType mapType) {
            return containsDate(mapType.getKeyType()) || containsDate(mapType.getValueType());
        }

        return cqlType != null && cqlType.getProtocolCode() == ProtocolConstants.DataType.DATE;
    }

    /**
     * Returns whether {@code source}, converted to an {@code Instant} of {@code epochMilli} epoch milliseconds, is a number that is
     * not that many milliseconds: one with a fractional part, a {@code NaN} or infinite one, or one beyond the {@code long} range
     * (which {@code N.convert} saturates or, for a {@code BigInteger} or {@code BigDecimal}, wraps around). A non-number source is
     * never lossy. An integral {@code long}-ranged number (see {@link #isExactLongNumber(Number)}) is compared exactly, so
     * {@code Long.MAX_VALUE} and {@code Long.MIN_VALUE} bind; a {@code BigInteger} is lossy if it needs more than 63 bits, a
     * {@code BigDecimal} unless it is exactly a {@code long}; any other number by its {@code double} value.
     */
    private static boolean isLossyEpochMillis(final Object source, final long epochMilli) {
        if (!(source instanceof final Number number)) {
            return false;
        } else if (isExactLongNumber(number)) {
            // WHY: comparing through doubleValue() rounded Long.MAX_VALUE (and every long within 512 of it) to 2^63, which the
            // saturation check below rejects, so a Long.MAX_VALUE sentinel timestamp failed although it is an exact epoch-milli value.
            return number.longValue() != epochMilli;
        } else if (number instanceof final BigInteger integer) {
            return integer.bitLength() > 63 || integer.longValue() != epochMilli;
        } else if (number instanceof final BigDecimal decimal) {
            try {
                return decimal.longValueExact() != epochMilli;
            } catch (final ArithmeticException e) {
                return true; // a fractional part, or beyond the long range
            }
        }

        // A Float, Double or another possibly fractional number (Fraction, MutableDouble, DoubleAdder, an unknown Number type).
        final double d = number.doubleValue();

        // 0x1p63 (2^63) is one past Long.MAX_VALUE but equals (double) Long.MAX_VALUE, so the saturated result would pass the
        // final comparison; reject it (and anything at or above it) explicitly. Only a non-integral number type gets here, so a
        // long rounded up to 2^63 (Long.MAX_VALUE) is no longer rejected by it.
        return !Double.isFinite(d) || d != Math.rint(d) || d >= 0x1p63 || (double) epochMilli != d;
    }

    /**
     * Returns whether {@code number} is of a JDK or abacus integral type no wider than {@code long} ({@code Long}, {@code Integer},
     * {@code Short}, {@code Byte}, their atomic, adder/accumulator and abacus {@code Mutable*} forms), whose {@code longValue()} is
     * its exact value. Any other {@code Number} type may be fractional (an abacus {@code Fraction}, a {@code MutableDouble}).
     */
    private static boolean isExactLongNumber(final Number number) {
        return number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte
                || number instanceof java.util.concurrent.atomic.AtomicLong || number instanceof java.util.concurrent.atomic.AtomicInteger
                || number instanceof java.util.concurrent.atomic.LongAdder || number instanceof java.util.concurrent.atomic.LongAccumulator
                || number instanceof com.landawn.abacus.util.MutableLong || number instanceof com.landawn.abacus.util.MutableInt
                || number instanceof com.landawn.abacus.util.MutableShort || number instanceof com.landawn.abacus.util.MutableByte;
    }

    /**
     * Returns whether converting the bind value {@code source} produced a different number {@code converted}: a number with a
     * fractional part (a {@code Double}, {@code Float}, {@code BigDecimal}, or another {@link Number} such as an abacus
     * {@code Fraction} or {@code MutableDouble}) converted to an integer type, or a finite number converted to an infinite
     * {@code Float} or {@code Double}. (A non-finite value, or an integral value out of the integer type's range, already makes
     * {@code N.convert} throw {@link ArithmeticException}; rounding to the nearest {@code float}/{@code double} is not a change.)
     */
    private static boolean isLossyNumberConversion(final Object source, final Object converted) {
        if (!(source instanceof final Number number)) {
            return false;
        }

        // WHY: the first version tested only Double/Float/BigDecimal sources. N.convert truncates any Number through
        // intValue()/longValue(), so a Fraction 3/2 or MutableDouble 1.5 was still bound as 1; and it took every other Number for
        // finite, so an infinite MutableDouble/MutableFloat/DoubleAdder bound to a float or double column (which stays Infinity)
        // was rejected "without changing it: it would be bound as Infinity". Only BigDecimal and BigInteger values are finite
        // whatever their double value (which overflows to Infinity for a huge value); any other number is as finite as its
        // double value, and an integral one (Long, AtomicLong, MutableInt, ...) always has an integral double value.
        if (converted instanceof Float || converted instanceof Double) {
            return Double.isInfinite(((Number) converted).doubleValue())
                    && (number instanceof BigDecimal || number instanceof BigInteger || Double.isFinite(number.doubleValue()));
        } else if (converted instanceof Byte || converted instanceof Short || converted instanceof Integer || converted instanceof Long
                || converted instanceof BigInteger) {
            if (number instanceof final BigDecimal decimal) {
                return decimal.signum() != 0 && decimal.stripTrailingZeros().scale() > 0;
            }

            // A Float widens to double exactly; a huge BigInteger gives Infinity, which rint keeps.
            final double d = number.doubleValue();

            return d != Math.rint(d);
        }

        return false;
    }

    // "parameter 'name' (index i)", or "parameter at index i" when no name is known, for bind error messages. A ParsedCql marker name
    // (":name" or "#{name}") is preferred; otherwise the prepared statement's variable name (the bound column) is used.
    private static String describeParameter(final ColumnDefinitions variables, final Map<Integer, String> namedParameters, final int index) {
        if (variables == null && namedParameters == null) {
            // An element of a vector field of a UDT (see setUdtField), which no parameter holds directly.
            return "a vector element";
        }

        String name = namedParameters == null ? null : namedParameters.get(index);

        if (Strings.isEmpty(name)) {
            final ColumnDefinition variable = variables.get(index);
            final CqlIdentifier id = variable == null ? null : variable.getName();
            name = id == null ? null : id.asInternal();
        }

        return Strings.isEmpty(name) ? "parameter at index " + index : "parameter '" + name + "' (index " + index + ")";
    }

    /**
     * Converts a driver-decoded column or field value to {@code targetClass}. A CQL time, which the driver decodes as a
     * {@link LocalTime}, becomes a value of each supported date/time type (see {@link #fromTimeOfDay(LocalTime, Class)});
     * {@code N.convert} parses the LocalTime's text and rejects it for those types.
     * A CQL timestamp, decoded as an {@link Instant}, read into a {@link LocalDate}, {@link LocalTime} or
     * {@link java.time.OffsetTime} target is that instant's date or time of day in the JVM default time zone, and a CQL date,
     * decoded as a {@link LocalDate}, read into a {@link java.time.LocalDateTime}, {@link java.time.ZonedDateTime} or
     * {@link java.time.OffsetDateTime} target is the start of that day (in the JVM default time zone for the zoned targets);
     * {@code N.convert} parses the value's text and rejects these pairs, except a timestamp into a {@code LocalDate} or
     * {@code LocalTime}, which it converts in the default zone too.
     * A {@code byte[]} (a blob a registered codec decoded) read into a text target (see {@link #isBlobTextTarget(Class)}) is read
     * as a blob decoded as a {@code ByteBuffer} is: the base64 text of its bytes ({@code N.convert} renders the array text
     * {@code "[65, 66]"}), or, for a {@code Comparable} target, which a {@code ByteBuffer} is an instance of, a buffer of its bytes.
     * A UDT or tuple value read into a text target ({@code String}, {@code CharSequence}, {@code StringBuilder},
     * {@code StringBuffer}), a map or a bean is converted as a property of that class converts it (see
     * {@link #toStructValue(Type, Object)}): its CQL text, the UDT's field map, the UDT read as that bean; a tuple, which has no
     * field names, is rejected for a map or bean target. So is one read into an object array ({@code queryForSingleValue(Map[].class)},
     * an array of beans): the array of the one value so converted. A collection or map holding such driver values read into a text
     * target is its CQL literal, and any other collection or map read into one is the text of its elements' texts (see
     * {@link #textElements(Object)}); a map read into an array of text or of maps ({@code String[]}, {@code Map[]}) is the array of
     * the one element, the map's text or the map converted (see {@link #toElementValue(Type, Object)}). A {@code vector} value (a
     * {@link CqlVector}) read into a text target
     * is the vector's text with each element's text ({@code [1.5, 2.0, 3.25]}; a blob element as its base64 text), and one read into
     * a collection or array class it is not an instance of is the list of its elements, converted to that class.
     * Every other value is converted by {@link #convertValue(Object, Class)}. A null value becomes the default value of
     * {@code targetClass}: the primitive default, an empty value for Optional/Nullable/OptionalInt-like types, and null
     * for wrappers and other reference types.
     * @throws RuntimeException if {@code value} cannot be converted to {@code targetClass}
     */
    @SuppressWarnings("unchecked")
    private static <T> T decodeValue(final Object value, final Class<T> targetClass) throws RuntimeException {
        if (value instanceof final LocalTime localTime && isTimeOfDayTarget(targetClass)) {
            return (T) fromTimeOfDay(localTime, targetClass);
        } else if (value instanceof final Instant instant
                && (targetClass == LocalDate.class || targetClass == LocalTime.class || targetClass == java.time.OffsetTime.class)) {
            // WHY: N.convert fails for an OffsetTime target (IllegalArgumentException), so a timestamp column could not be read into
            // one although the driver 3 executor reads a timestamp (a Date) into a LocalDate or LocalTime in the JVM default zone.
            // The zone rule of all three targets is stated here: the same zone as the LocalDateTime read (convertValue), so each
            // agrees with LocalDateTime.ofInstant(instant, systemDefault()). (N.convert gives the same LocalDate and LocalTime.)
            final java.time.ZonedDateTime zoned = instant.atZone(java.time.ZoneId.systemDefault());

            return (T) (targetClass == LocalDate.class ? zoned.toLocalDate()
                    : targetClass == LocalTime.class ? zoned.toLocalTime() : zoned.toOffsetDateTime().toOffsetTime());
        } else if (value instanceof final LocalDate localDate && (targetClass == java.time.LocalDateTime.class || targetClass == java.time.ZonedDateTime.class
                || targetClass == java.time.OffsetDateTime.class)) {
            // WHY: N.convert parses the date-only toString() as a date-time and throws DateTimeParseException, so a date column could
            // not be read into these targets, while a Date, Timestamp or Calendar target receives the start of that day in the JVM
            // default zone (N.convert's LocalDate conversion); the zoned targets get that same instant (as an Instant target does).
            if (targetClass == java.time.LocalDateTime.class) {
                return (T) localDate.atStartOfDay();
            }

            final java.time.ZonedDateTime startOfDay = localDate.atStartOfDay(java.time.ZoneId.systemDefault());

            return (T) (targetClass == java.time.ZonedDateTime.class ? startOfDay : startOfDay.toOffsetDateTime());
        } else if (value instanceof final byte[] bytes && isBlobTextTarget(targetClass)) {
            // WHY: a byte[] read here is a blob a registered codec decoded (the elements of a list<blob> codec to List<byte[]>, a
            // custom type's codec); N.convert rendered it as its array text ("[65, 66]") for a String, Optional<String> or
            // List<String> target, where the same blob decoded as the driver's ByteBuffer reads as its base64 text ("QUI="). Read
            // it by that blob rule. Only reads: a byte[] bound to a text column keeps N.convert's text (convertValue).
            return convertValue(ByteBuffer.wrap(bytes), targetClass);
        } else if ((value instanceof UdtValue || value instanceof TupleValue) && !targetClass.isInstance(value)
                && (isStructTextClass(targetClass) || Map.class.isAssignableFrom(targetClass) || isStructBeanClass(targetClass)
                        || (targetClass.isArray() && !targetClass.getComponentType().isPrimitive()))) {
            // WHY: a UDT or tuple value read into a text target without a declared type (a single-value String.class row, a
            // String[] row) reached N.convert, which reads the driver objects through their getters and fails (ParsingException),
            // and one read into a Map or bean class (queryForSingleValue(Addr.class), a Map[] or Addr[] row) was silently read as
            // the map {type=UDT(...)} or an EMPTY bean. A property of that class holds the CQL text, the UDT's field map or the
            // bean (toStructValue), and so does this target; a tuple is rejected for a map or bean there, as everywhere. So does an
            // object array of them (queryForSingleValue(Map[].class)): the array of the one value so converted.
            return (T) toElementValue(N.typeOf(targetClass), value);
        } else if ((value instanceof Collection || value instanceof Map || value instanceof CqlVector) && isStructTextClass(targetClass)) {
            // WHY: a list, set or map holding UDT or tuple values read into a text target without a declared type reached
            // N.convert and failed the same way; a property of that type holds the CQL literal (toElementValue), and so does this
            // target. Every collection, map or vector takes that route, for its other text rules (see textElements).
            return (T) toElementValue(N.typeOf(targetClass), value);
        } else if (value instanceof Map && targetClass.isArray() && isMapAsOneElementOf(N.typeOf(targetClass), value)) {
            // A map read into String[] or Map[] (a single-value row class): the map as the one element, as for a property of that type.
            return (T) toElementValue(N.typeOf(targetClass), value);
        } else if (value instanceof final CqlVector<?> vector && !targetClass.isInstance(value)
                && (Collection.class.isAssignableFrom(targetClass) || targetClass.isArray())) {
            // WHY: N.convert does not iterate a vector (an Iterable, not a Collection) for a collection class: a vector column read
            // into a List.class target was a list of ONE element, the vector. It is read as the list of its elements, converted to a
            // declared element type by the rules of a collection element (a Float[] or LocalDateTime[] target).
            final Type<?> type = N.typeOf(targetClass);

            return (T) (isArrayContainerOf(type, value) ? toElementValue(type, value) : convertValue(arrayElements(vector), targetClass));
        }

        // Keep null on the conversion path: it supplies the target's default (primitive default, empty Optional-like, or null).
        return convertValue(value, targetClass);
    }

    // Whether a byte[] blob read into targetClass is read by convertValue's ByteBuffer blob rules (as the same blob decoded as a
    // ByteBuffer is): a type a String is an instance of and a byte[] is not (String, CharSequence, Comparable, ...), or a
    // CharSequence class abacus builds from text (a StringBuilder or StringBuffer). Such a target receives the base64 text of the
    // bytes, except one the wrapped buffer is itself an instance of: a ByteBuffer is Comparable, so a Comparable target receives a
    // ByteBuffer of the bytes, not text.
    private static boolean isBlobTextTarget(final Class<?> targetClass) {
        return isTextTarget(targetClass, EMPTY_BYTES);
    }

    private static final byte[] EMPTY_BYTES = {};

    // Whether value, a driver value that is not text (a blob's bytes, an inet's InetAddress), is read into targetClass as its
    // text: a type a String is an instance of and value is not (String, CharSequence, Comparable, ...), or a CharSequence class
    // abacus builds from text (a StringBuilder or StringBuffer). A target value already is (Object, or Serializable for an
    // InetAddress) keeps the value.
    private static boolean isTextTarget(final Class<?> targetClass, final Object value) {
        return !targetClass.isInstance(value)
                && (targetClass.isAssignableFrom(String.class) || (CharSequence.class.isAssignableFrom(targetClass) && N.typeOf(targetClass).isCharSequence()));
    }

    // Whether cls is a text class a UDT or tuple value, or a collection or map holding them, is read into as its CQL text: String,
    // CharSequence, or a CharSequence class abacus builds from text (a StringBuilder or StringBuffer).
    private static boolean isStructTextClass(final Class<?> cls) {
        return cls == CharSequence.class || isBlobTextClass(cls);
    }

    // The date/time types a time column or UDT field is read into. A LocalTime, Date, or Calendar bound to time reads back
    // its time of day; the java.time date-time types, which this executor does not bind to time, receive it on 1970-01-01.
    private static boolean isTimeOfDayTarget(final Class<?> targetClass) {
        return targetClass == LocalTime.class || Date.class.isAssignableFrom(targetClass) || Calendar.class.isAssignableFrom(targetClass)
                || targetClass == Instant.class || targetClass == java.time.LocalDateTime.class || targetClass == java.time.OffsetDateTime.class
                || targetClass == java.time.ZonedDateTime.class || targetClass == java.time.OffsetTime.class;
    }

    /**
     * Converts a CQL time of day to a date/time target: the time itself for {@code LocalTime}, and otherwise that time of day on
     * 1970-01-01 in the current JVM default zone, the date a {@code java.sql.Time} carries. A {@code Date} or {@code Calendar}
     * bound to a time column or field therefore reads back with the same local time of day while the JVM default zone is
     * unchanged (a Date is bound in the zone captured when Abacus initialized); the date part is not stored. A
     * {@code java.sql.Time} keeps milliseconds and a {@code Timestamp} nanoseconds.
     */
    private static Object fromTimeOfDay(final LocalTime localTime, final Class<?> targetClass) {
        if (targetClass == LocalTime.class) {
            return localTime;
        } else if (targetClass == java.sql.Time.class) {
            // N.convert parses the LocalTime's text and rejects both a fractional second ("01:02:03.456", usual for a CQL time,
            // which has nanosecond precision) and a whole minute ("01:02", e.g. midnight "00:00"). Same local time of day on
            // 1970-01-01 as the standard conversion gives for whole seconds, plus the milliseconds.
            final java.sql.Time time = java.sql.Time.valueOf(localTime);
            time.setTime(time.getTime() + localTime.getNano() / 1_000_000);

            return time;
        }

        final java.time.LocalDateTime dateTime = LocalDate.EPOCH.atTime(localTime);

        if (targetClass == java.time.LocalDateTime.class) {
            return dateTime;
        } else if (targetClass == java.time.OffsetTime.class) {
            return localTime.atOffset(java.time.ZoneId.systemDefault().getRules().getOffset(dateTime));
        }

        final java.time.ZonedDateTime zonedDateTime = dateTime.atZone(java.time.ZoneId.systemDefault());

        if (targetClass == java.time.ZonedDateTime.class) {
            return zonedDateTime;
        } else if (targetClass == java.time.OffsetDateTime.class) {
            return zonedDateTime.toOffsetDateTime();
        } else if (targetClass == Instant.class) {
            return zonedDateTime.toInstant();
        }

        // Date (including java.sql.Timestamp) and Calendar: N.convert reads a LocalDateTime in the current default zone.
        return N.convert(dateTime, targetClass);
    }

    /**
     * Converts a driver-decoded value for {@link PropInfo#setPropValue(Object, Object)} where that method's own conversion
     * fails: it turns a BLOB {@link ByteBuffer} into {@code null} for a {@code byte[]} property, rejects a {@link LocalTime}
     * for a {@code java.sql.Time} or other date/time property (see {@link #fromTimeOfDay(LocalTime, Class)}), rejects a
     * {@code timestamp} {@link Instant} for a {@link java.time.OffsetTime} property and would express it at offset UTC for a
     * {@link java.time.ZonedDateTime}/{@link java.time.OffsetDateTime} property (a {@link java.time.LocalDateTime},
     * {@link LocalDate} or {@link LocalTime} property is routed here as well, so that one zone rule covers every
     * {@code java.time} target), rejects a {@code date} {@link LocalDate} for an
     * {@code Instant}, {@code LocalDateTime}, {@code ZonedDateTime} or {@code OffsetDateTime} property (see
     * {@link #decodeValue(Object, Class)} and {@link #convertValue(Object, Class)}: the JVM default zone is used), renders an
     * {@code inet} {@link InetAddress} as {@code "/address"} for a {@code String} or other text property (see
     * {@link #isTextTarget(Class, Object)}), decodes base64 text for a {@code ByteBuffer} property into a buffer with no remaining
     * bytes (here it is positioned at 0), turns a BLOB {@code ByteBuffer} into
     * {@code ""} for a {@code String} property (here it becomes the base64 text of the buffer's remaining bytes), and into
     * {@code null}, a primitive default or an empty value for a property of a type without a blob form, such as a number, date/time,
     * {@code UUID} or {@code Map} (here it is rejected, see {@link #convertValue(Object, Class)}), and turns a {@code byte[]} (a
     * blob a registered codec decoded: a codec for a custom type, or a collection codec whose elements are {@code byte[]}; the
     * driver always decodes a {@code blob} column or field itself, as a {@code ByteBuffer}) into a buffer with no remaining bytes for
     * a {@code ByteBuffer} property (here it is a buffer of those bytes at position 0) and into its array text ({@code "[65, 66]"})
     * for a {@code String} or other text property (here it is the base64 text of the bytes, as for a {@code ByteBuffer}). Any other
     * value, and a {@code ByteBuffer} for a collection property (see {@link #toPropValue(PropInfo, Object)}), is returned unchanged.
     * @throws RuntimeException if {@code value} cannot be converted to {@code propClass}
     */
    private static Object toPropValue(final Class<?> propClass, final Object value) throws RuntimeException {
        // WHY: PropInfo.setPropValue converts through N.convert, which fails for Instant -> OffsetTime and throws
        // DateTimeParseException for LocalDate -> Instant or a java.time date-time, yields offset UTC for Instant ->
        // ZonedDateTime/OffsetDateTime, renders InetAddress.toString() for a String, and encodes only the bytes before a ByteBuffer's
        // position ("" for a blob) for a String; route those pairs through decodeValue like the other driver values it cannot map
        // (and Instant -> LocalDateTime, LocalDate or LocalTime with them, whose default-zone rule decodeValue states).
        // A ByteBuffer for any other non-collection property was converted from that same empty text (a Long or UUID property
        // silently became null, an int 0); decodeValue rejects such a target instead.
        // WHY: a byte[] (a blob a registered codec decoded: a custom type's codec, or the elements of a collection
        // codec such as one for list<blob> <-> List<byte[]>; ExtraTypeCodecs.BLOB_TO_ARRAY never applies to a blob column or field,
        // whose driver codec the registry returns first) for a ByteBuffer property: N.convert's buffer was positioned at its limit
        // (no remaining bytes), where extractData's decodeValue wraps the bytes (position 0, remaining = length). WHY: and
        // for a text property, which N.convert gave the array text "[65, 66]": decodeValue reads it by the blob text rule (base64).
        // WHY: an InetAddress for every text property (see isTextTarget), not only a String one: a CharSequence, Comparable,
        // StringBuilder or StringBuffer property still received N.convert's "/127.0.0.1"; and text for a ByteBuffer property (the
        // base64 text a ByteBuffer bound to a text column is stored as), which N.convert decoded into a buffer positioned at its
        // limit, with nothing remaining (convertValue decodes it positioned at 0).
        return (value instanceof ByteBuffer && !propClass.isInstance(value) && !Collection.class.isAssignableFrom(propClass))
                || (value instanceof byte[] && (propClass == ByteBuffer.class || isBlobTextTarget(propClass)))
                || (value instanceof CharSequence && propClass == ByteBuffer.class && isBlobTextClass(value.getClass()))
                || (value instanceof LocalTime && propClass != LocalTime.class && isTimeOfDayTarget(propClass))
                || (value instanceof Instant && (propClass == java.time.LocalDateTime.class || propClass == java.time.ZonedDateTime.class
                        || propClass == java.time.OffsetDateTime.class || propClass == LocalDate.class || propClass == LocalTime.class
                        || propClass == java.time.OffsetTime.class))
                || (value instanceof LocalDate && (propClass == Instant.class || propClass == java.time.LocalDateTime.class
                        || propClass == java.time.ZonedDateTime.class || propClass == java.time.OffsetDateTime.class))
                || (value instanceof InetAddress && isTextTarget(propClass, value)) ? decodeValue(value, propClass) : value;
    }

    /**
     * Converts a driver-decoded value for {@code propInfo}, as {@link PropInfo#setPropValue(Object, Object)} then stores it. A UDT
     * or tuple value that is not already of the property's class is converted by {@link #toElementValue(Type, Object)} (see
     * {@link #toStructValue(Type, Object)}). A collection or map for a property declared as a parameterized collection or map, or as an object array, has its elements
     * (keys and values) converted to the declared element types (see {@link #toContainerValue(Type, Object)}); every non-null value
     * that is not already an instance of an {@code Optional}, {@code Nullable} or {@code Holder} property's class (a temporal,
     * inet, blob or container driver value, not only a {@code ByteBuffer}) becomes that wrapper of the value converted to the
     * declared element type, and a {@code ByteBuffer} (a blob), or any other single value except text, a UDT or a tuple value, for a
     * parameterized collection or an object-array property a container of that single element converted to the element type,
     * except an array other than {@code byte[]}: that is converted element by element as a driver collection is (an {@code int[]}
     * into a {@code List<Integer>} is {@code [1, 2]}) unless the property's element type is that array's type (an {@code int[]} into
     * a {@code List<int[]>} is its one element), while a {@code byte[]} is always the one element (all by
     * {@link #toElementValue(Type, Object)}). A {@code vector} ({@link CqlVector}) is converted element by element as such an
     * array is, is its text for a text property, and is the list of its elements for a primitive-array property (converted by
     * {@code PropInfo.setPropValue} as a {@code list} column's list is); a map for a collection or array of text or of maps is its
     * one element (see {@link #isMapAsOneElementOf(Type, Object)}); any other value is converted as
     * {@link #toPropValue(Class, Object)} converts it.
     * @throws RuntimeException if {@code value}, or one of its elements, cannot be converted to the property's (element) type
     */
    private static Object toPropValue(final PropInfo propInfo, final Object value) throws RuntimeException {
        if ((value instanceof UdtValue || value instanceof TupleValue) && !propInfo.clazz.isInstance(value)) {
            // WHY: a UDT or tuple value gets the struct rules (toStructValue), for a column and a nested UDT field, on this path
            // and the Dataset path alike: PropInfo.setPropValue's N.convert read the value's getters, so a Map property held
            // {type=...} and a bean property an empty bean, and a List<Addr>, List<String> or Map<String, Object>[] property failed
            // with ParsingException.
            return toElementValue(propInfo.type, value);
        }

        if ((value != null && isObjectWrapperClass(propInfo.clazz) && !propInfo.clazz.isInstance(value))
                || (value instanceof ByteBuffer && propInfo.type.isCollection())) {
            // Route non-null values for Optional/Nullable/Holder properties (and blobs for collection properties) through
            // toElementValue so temporal/inet/blob/container driver values convert to the wrapper's declared element type instead of
            // failing inside PropInfo.setPropValue's raw N.convert (e.g. Instant -> Optional<LocalDateTime> or InetAddress -> Optional<String>).
            return toElementValue(propInfo.type, value);
        }

        if (isSingleElementOf(propInfo.type, value) || isArrayContainerOf(propInfo.type, value)) {
            // WHY: PropInfo.setPropValue's N.convert failed (ParsingException) for a timestamp's Instant into a
            // LocalDateTime[] or List<LocalDateTime> and (DateTimeParseException) for a date into a LocalDateTime[]; the one element
            // now gets the conversion a scalar property of the element type gets, as the Dataset path does (toElementValue). An
            // array (not byte[]) is converted as the collection of its elements (see isArrayContainerOf).
            return toElementValue(propInfo.type, value);
        }

        if (value instanceof Collection || value instanceof Map || value instanceof CqlVector) {
            if (isStructTextClass(propInfo.clazz) || isMapAsOneElementOf(propInfo.type, value)) {
                // A collection, map or vector for a text property: its text by the rules of toElementValue (the CQL literal of one
                // that holds UDT or tuple values, else the text of its elements' texts: see textElements); a map for a collection or
                // array of text or of maps: that container of the one element, the map converted (see isMapAsOneElementOf).
                return toElementValue(propInfo.type, value);
            } else if (value instanceof CqlVector) {
                // WHY: for a primitive array (an int[] for a vector<float>), the list of the elements, as a list<float> column
                // reaches PropInfo.setPropValue's N.convert (which truncates 1.5 to 1); N.convert failed for the vector itself
                // (NumberFormatException, "1.5" as an int). Any other property it is no container of (Object, CqlVector, Iterable)
                // keeps the vector, for PropInfo.setPropValue.
                return propInfo.clazz.isArray() ? arrayElements(value) : value;
            }

            // WHY: PropInfo.setPropValue stores a driver collection or map as is when the property's raw class accepts it (a List
            // property, an ArrayList), so a List<byte[]> or List<String> property of a list<blob> column held ByteBuffers, a
            // List<LocalDateTime> of a list<timestamp> held Instants and a Set<String> of a set<inet> held InetAddresses: heap
            // pollution that failed with ClassCastException where the elements were used. The elements now get the conversions a
            // top-level value of the element type gets. A container whose elements all fit is stored as before (no copy).
            final Object converted = toContainerValue(propInfo.type, value);

            if (converted != value) {
                return propInfo.clazz.isInstance(converted) ? converted : N.convert(converted, propInfo.type);
            }

            return value;
        }

        if (value instanceof CharSequence && !ByteBuffer.class.equals(propInfo.clazz) && !propInfo.clazz.isInstance(value)
                && holdsByteBufferType(propInfo.type)) {
            // Text for a collection or array of ByteBuffers: parsed as the container's text form, its buffers decoded positioned at
            // 0 (see toElementValue).
            return toElementValue(propInfo.type, value);
        }

        return toPropValue(propInfo.clazz, value);
    }

    // Whether type is the ByteBuffer type, or a collection, map, array or Optional-like type holding it.
    private static boolean holdsByteBufferType(final Type<?> type) {
        return holdsByteBufferType(type, 0);
    }

    // The depth bound ends the walk of a type that holds itself (class Node extends ArrayList<Node>); real nesting is far shallower.
    private static boolean holdsByteBufferType(final Type<?> type, final int depth) {
        if (type == null || depth > 8) {
            return false;
        } else if (type.javaType() == ByteBuffer.class) {
            return true;
        }

        final Type<?> elementType = type.elementType();

        if (elementType != null && elementType != type && holdsByteBufferType(elementType, depth + 1)) {
            return true;
        }

        for (final Type<?> parameterType : type.parameterTypes()) {
            if (parameterType != elementType && parameterType != type && holdsByteBufferType(parameterType, depth + 1)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Converts {@code text} to {@code type}, a collection, map, array or {@code Optional}-like type holding {@code ByteBuffer}s
     * (see {@link #holdsByteBufferType(Type)}), as {@code N.convert} parses the container's text form, with every
     * {@code ByteBuffer} (an element, a map key or value, at any depth) decoded from its base64 text into a buffer positioned at
     * 0; a set holds its buffers in the order of the text (a {@code LinkedHashSet} for a {@code Set}). Returns
     * {@link #NOT_A_WRAPPER} when the type has no name to derive the intermediate type from (the caller then converts as before).
     *
     * @throws IllegalArgumentException if a text is not valid base64; the message names {@code type}
     * @throws RuntimeException if {@code text} cannot be converted to the container: the exception {@code N.convert} throws for
     *         it and {@code type}
     */
    private static Object byteBuffersFromText(final Type<?> type, final CharSequence text) throws IllegalArgumentException, RuntimeException {
        // WHY: N.convert decodes each base64 text into a buffer positioned at its limit, with nothing remaining. Such buffers
        // are all equal (they compare their remaining bytes), so a Set<ByteBuffer> or the keys of a Map<ByteBuffer, V> collapsed
        // into one element, and a buffer cannot be repositioned once it is hashed in a set or map (its hash changes with its
        // position). The text is therefore converted to the same container of TEXT first (a StringBuilder for every ByteBuffer:
        // not a String, which N.convert takes for the collection's one element instead of parsing it), and the declared container
        // is then built from it, each text decoded into a readable buffer before it is added.
        // WHY: a Set is read as a List, and a map key as a String: N.convert hashes the elements of a set and the keys of a map
        // it parses, and a StringBuilder hashes by identity, so their order changed from one read to the next.
        final String shadowName = textShadowTypeName(type, 0);
        final Type<?> shadowType;

        try {
            shadowType = shadowName == null ? null : com.landawn.abacus.type.TypeFactory.getType(shadowName);
        } catch (final RuntimeException e) {
            return NOT_A_WRAPPER;
        }

        if (shadowType == null) {
            return NOT_A_WRAPPER;
        }

        final Object shadow;

        try {
            shadow = N.convert(text.toString(), shadowType);
        } catch (final RuntimeException e) {
            throw textConversionFailure(type, text, e);
        }

        try {
            return fromTextShadow(type, shadow, 0);
        } catch (final IllegalArgumentException e) {
            // A text that is not valid base64.
            throw new IllegalArgumentException("Cannot convert the text to " + type.name() + ": " + e.getMessage(), e);
        }
    }

    // The exception for text that cannot be converted to type (see byteBuffersFromText), which failed with shadowFailure: the one
    // N.convert of text to type itself throws, an IllegalArgumentException (text that is not valid base64) with a message naming
    // type; shadowFailure if that conversion does not fail.
    // WHY: the failure of the conversion to the container of text named that intermediate type ("cannot be read as
    // List<StringBuilder>"), and a JSON array for a Map<ByteBuffer, V> failed it at the end of the text (ParsingException), where
    // the conversion to the declared type names it and rejects that text as base64 (IllegalArgumentException).
    private static RuntimeException textConversionFailure(final Type<?> type, final CharSequence text, final RuntimeException shadowFailure) {
        try {
            N.convert(text.toString(), type);
        } catch (final IllegalArgumentException e) {
            return new IllegalArgumentException("Cannot convert the text to " + type.name() + ": " + e.getMessage(), e);
        } catch (final RuntimeException e) {
            return e;
        }

        return shadowFailure;
    }

    // The name of type with every ByteBuffer type in it replaced by StringBuilder, a map key's by String, and every set type by
    // the list of its element ("Set<ByteBuffer>" -> "List<StringBuilder>", "Map<ByteBuffer, List<ByteBuffer>>" ->
    // "Map<String, List<StringBuilder>>", "ByteBuffer[]" -> "StringBuilder[]"), or null when it cannot be derived from the type's
    // own name.
    private static String textShadowTypeName(final Type<?> type, final int depth) {
        if (type == null || depth > 8) {
            return null;
        } else if (type.javaType() == ByteBuffer.class) {
            return "StringBuilder";
        } else if (!holdsByteBufferType(type)) {
            return type.name();
        } else if (type.javaType().isArray()) {
            final String elementName = textShadowTypeName(type.elementType(), depth + 1);

            return elementName == null ? null : elementName + "[]";
        } else if (Set.class.isAssignableFrom(type.javaType())) {
            final String elementName = type.elementType() == null ? null : textShadowTypeName(type.elementType(), depth + 1);

            return elementName == null ? null : "List<" + elementName + ">";
        }

        final String name = type.name();
        final int parametersStart = name == null ? -1 : name.indexOf('<');
        final List<Type<?>> parameterTypes = type.parameterTypes();

        if (parametersStart <= 0 || parameterTypes.isEmpty()) {
            return null;
        }

        final boolean map = Map.class.isAssignableFrom(type.javaType());
        final StringBuilder sb = new StringBuilder(name.substring(0, parametersStart)).append('<');

        for (int i = 0, size = parameterTypes.size(); i < size; i++) {
            final String parameterName = map && i == 0 && parameterTypes.get(i).javaType() == ByteBuffer.class ? "String"
                    : textShadowTypeName(parameterTypes.get(i), depth + 1);

            if (parameterName == null) {
                return null;
            }

            sb.append(i == 0 ? "" : ", ").append(parameterName);
        }

        return sb.append('>').toString();
    }

    // The value of type built from shadow, the same container holding text (a CharSequence) wherever type holds a ByteBuffer
    // (see byteBuffersFromText): each such text decoded from base64 into a buffer positioned at 0, in a new collection, map or
    // array of the shadow's own class (a set: of type's class, a LinkedHashSet for the Set interface, filled in the shadow
    // list's order), or, where that cannot be created, in one converted to type's class. A part of type that holds no
    // ByteBuffer is taken from shadow as it is.
    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static Object fromTextShadow(final Type<?> type, final Object shadow, final int depth) {
        if (shadow == null || type == null || depth > 8) {
            return shadow;
        }

        final Class<?> cls = type.javaType();

        if (cls == ByteBuffer.class) {
            return shadow instanceof final CharSequence chars ? ByteBuffer.wrap(Strings.base64Decode(chars.toString())) : shadow;
        } else if (!holdsByteBufferType(type)) {
            return shadow;
        } else if (isObjectWrapperClass(cls)) {
            final Object content = wrappedValue(shadow);

            return content == null || content == NOT_A_WRAPPER ? shadow : toWrapperValue(cls, null, fromTextShadow(type.elementType(), content, depth + 1));
        } else if (shadow instanceof final Object[] array && cls.isArray()) {
            final Object[] result = N.newArray(cls.getComponentType(), array.length);

            for (int i = 0; i < array.length; i++) {
                result[i] = fromTextShadow(type.elementType(), array[i], depth + 1);
            }

            return result;
        } else if (shadow instanceof final Collection<?> collection && type.elementType() != null) {
            final boolean set = Set.class.isAssignableFrom(cls);
            Collection<Object> result;

            try {
                result = set && cls.isAssignableFrom(LinkedHashSet.class) ? new LinkedHashSet<>()
                        : N.newCollection((Class) (set ? cls : collection.getClass()), collection.size());
            } catch (final RuntimeException e) {
                result = set || collection instanceof Set ? new LinkedHashSet<>() : new ArrayList<>(collection.size());
            }

            for (final Object element : collection) {
                result.add(fromTextShadow(type.elementType(), element, depth + 1));
            }

            return cls.isInstance(result) ? result : N.convert(result, type);
        } else if (shadow instanceof final Map<?, ?> map && type.parameterTypes().size() == 2) {
            Map<Object, Object> result;

            try {
                result = N.newMap((Class) map.getClass(), map.size());
            } catch (final RuntimeException e) {
                result = N.newLinkedHashMap(map.size());
            }

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                result.put(fromTextShadow(type.parameterTypes().get(0), entry.getKey(), depth + 1),
                        fromTextShadow(type.parameterTypes().get(1), entry.getValue(), depth + 1));
            }

            return cls.isInstance(result) ? result : N.convert(result, type);
        }

        return shadow;
    }

    // value, a driver-decoded collection or map about to be converted to text, with each element, key and value in it (at any
    // collection depth) that N.convert does not write as its text replaced by its text, as an element of a List<String> (a value
    // of a Map<String, String>) target of the same column holds it (toElementValue): a blob (a ByteBuffer, or a byte[] a
    // registered codec decoded) its base64 text, an inet its address text, a timestamp its ISO-8601 text, a date, time, duration
    // or uuid its text, a vector its own text with each element's text in it ("[QUI=, Qw==]"), a UDT or tuple value (in a vector)
    // its CQL text. Text, numbers and booleans are kept (N.convert writes them as their text: a list<int> reads as
    // "[1, 2]"), and so is a bean a registered codec decoded (written as its JSON object, as before); an array other than a
    // byte[] (a collection a registered codec decoded) is walked as a collection. A copy (an ArrayList, also for an array, a
    // LinkedHashSet for a Set, a LinkedHashMap, in the driver's order), or value itself when nothing in it changes. Same rule as
    // the driver 3 executor.
    // WHY: the text conversion of a list<blob> read into a String target or property rendered each buffer by N.convert, which
    // encodes only the bytes before the buffer's position: ["", ""] for the blobs the driver decodes; that of a list of inet or
    // duration values failed the row (ParsingException), and that of a list<timestamp> held epoch milliseconds
    // ([1577934245678]), where a List<String> target holds each element's text.
    private static Object textElements(final Object value) {
        if (value == null || value instanceof CharSequence || value instanceof Number || value instanceof Boolean) {
            return value;
        } else if (value instanceof final ByteBuffer byteBuffer) {
            return Strings.base64Encode(remainingBytes(byteBuffer));
        } else if (value instanceof final byte[] bytes) {
            return Strings.base64Encode(bytes);
        } else if (value instanceof final Collection<?> collection) {
            final List<Object> converted = new ArrayList<>(collection.size());
            boolean changed = false;

            for (final Object element : collection) {
                final Object textElement = textElements(element);
                changed |= textElement != element;
                converted.add(textElement);
            }

            return !changed ? value : value instanceof Set ? new LinkedHashSet<>(converted) : converted;
        } else if (value instanceof final Map<?, ?> map) {
            final Map<Object, Object> converted = N.newLinkedHashMap(map.size());
            boolean changed = false;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object textKey = textElements(entry.getKey());
                final Object textValue = textElements(entry.getValue());
                changed |= textKey != entry.getKey() || textValue != entry.getValue();
                converted.put(textKey, textValue);
            }

            return changed ? converted : value;
        } else if (value instanceof final CqlVector<?> vector) {
            // WHY: a vector (a Cassandra 5 vector<...> column or element) is written as its own text ("[1.5, 2.0, 3.25]"), which
            // wrote a blob element as the buffer's toString(); its elements take these rules and the result is the vector's text
            // with each element's text in it, also as an element of a collection or map (N.convert cannot write a CqlVector nested
            // in one: ParsingException).
            final List<Object> converted = new ArrayList<>(vector.size());
            boolean changed = false;

            for (final Object element : vector) {
                final Object textElement = textElements(element);
                changed |= textElement != element;
                converted.add(textElement);
            }

            return N.convert(changed ? CqlVector.newInstance(converted) : value, String.class);
        } else if (value instanceof UdtValue || value instanceof TupleValue) {
            // A UDT or tuple value (an element of a vector, whose text a collection's CQL literal does not cover): its CQL text.
            return toStructValue(STRING_TYPE, value);
        } else if (value.getClass().isArray()) {
            // WHY: an array other than a blob's byte[] is the collection a registered codec decoded (ExtraTypeCodecs
            // INT_LIST_TO_ARRAY or listToArrayOf: an int[], double[] or String[]); as an element's text it was the text of the
            // array, quoted ("[\"[1, 2]\"]" where the same column without that codec reads as [[1, 2]]). Its elements take these
            // rules, and it is written as N.convert writes an array (as a list): the text does not depend on the codec.
            final int length = java.lang.reflect.Array.getLength(value);
            final List<Object> converted = new ArrayList<>(length);
            boolean changed = false;

            for (int i = 0; i < length; i++) {
                final Object element = java.lang.reflect.Array.get(value, i);
                final Object textElement = textElements(element);
                changed |= textElement != element;
                converted.add(textElement);
            }

            return changed ? converted : value;
        } else if (isStructBeanClass(value.getClass())) {
            return value;
        }

        return toElementValue(STRING_TYPE, value);
    }

    private static final Type<String> STRING_TYPE = N.typeOf(String.class);

    /**
     * Converts the elements of a driver-decoded collection (for a collection or object-array {@code type}) or the keys and values of
     * a map (for a map {@code type}) to the element types {@code type} declares, by {@link #toElementValue(Type, Object)}. Returns
     * {@code value} itself when every element already fits (or {@code type} declares no element types); otherwise a new
     * {@link ArrayList} (a {@link LinkedHashSet} for a set type, or a {@code Set} value of a type that a {@code LinkedHashSet}
     * satisfies) or {@link LinkedHashMap} of the converted elements, in the driver's iteration order, which the caller converts to
     * the declared container class if it is not one already.
     * @throws RuntimeException if an element cannot be converted to its declared type
     */
    private static Object toContainerValue(final Type<?> type, final Object value) throws RuntimeException {
        if (value instanceof final Collection<?> collection && (type.isCollection() || type.isObjectArray())) {
            final Type<?> elementType = type.elementType();

            if (elementType == null) {
                return value;
            }

            List<Object> converted = null;
            int index = 0;

            for (final Object element : collection) {
                final Object elementValue = toElementValue(elementType, element);

                if (converted != null) {
                    converted.add(elementValue);
                } else if (elementValue != element) {
                    // The first element that changes: copy the elements before it, which fit as they are.
                    converted = new ArrayList<>(collection.size());
                    final Iterator<?> iter = collection.iterator();

                    for (int i = 0; i < index; i++) {
                        converted.add(iter.next());
                    }

                    converted.add(elementValue);
                }

                index++;
            }

            if (converted == null) {
                return value;
            }

            return type.isSet() || (collection instanceof Set && type.javaType().isAssignableFrom(LinkedHashSet.class)) ? new LinkedHashSet<>(converted)
                    : converted;
        } else if (value instanceof final Map<?, ?> map && type.isMap()) {
            final List<Type<?>> parameterTypes = type.parameterTypes();

            if (parameterTypes.size() != 2) {
                return value;
            }

            final Type<?> keyType = parameterTypes.get(0);
            final Type<?> valueType = parameterTypes.get(1);
            Map<Object, Object> converted = null;
            int index = 0;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object key = toElementValue(keyType, entry.getKey());
                final Object entryValue = toElementValue(valueType, entry.getValue());

                if (converted != null) {
                    converted.put(key, entryValue);
                } else if (key != entry.getKey() || entryValue != entry.getValue()) {
                    converted = N.newLinkedHashMap(map.size());
                    final Iterator<? extends Map.Entry<?, ?>> iter = map.entrySet().iterator();

                    for (int i = 0; i < index; i++) {
                        final Map.Entry<?, ?> previous = iter.next();
                        converted.put(previous.getKey(), previous.getValue());
                    }

                    converted.put(key, entryValue);
                }

                index++;
            }

            return converted == null ? value : converted;
        }

        return value;
    }

    /**
     * Converts one element (or map key or value) of a driver-decoded collection or map to {@code type}, as a top-level column value
     * of that type is converted ({@link #decodeValue(Object, Class)}): for example a {@code blob} to {@code byte[]} or base64 text, a
     * {@code timestamp} to a {@code LocalDateTime} in the JVM default zone, an {@code inet} to its address text. A nested
     * collection or map, and an array other than {@code byte[]} for a parameterized collection or an object-array {@code type}
     * (unless {@code type}'s element type is that array's type, which makes the array the one element; a {@code byte[]} is always
     * the one element), is converted element by element ({@link #toContainerValue(Type, Object)}) and then to {@code type}'s
     * container class (for example a {@code String[]}) if it is not one already; a value for an {@code Optional}, {@code Nullable} or
     * {@code Holder} type becomes that wrapper of the value converted to the declared element type (see
     * {@link #toWrapperValue(Class, Type, Object)}); a single value other than text for a parameterized collection or an
     * object-array {@code type} becomes that container of the value converted to the element type, as above (a {@code timestamp}
     * for a {@code LocalDateTime[]} is its date-time in the JVM default zone); text, and a single value for a map or other
     * parameterized {@code type}, is converted by {@code N.convert} to that type, type arguments included, except a blob, which for
     * a collection type becomes that
     * collection of the blob converted to the element type and is otherwise converted by {@link #decodeValue(Object, Class)}. Returns
     * {@code value} itself when it already is a {@code type} (a nested container: when its elements also fit), and keeps a
     * {@code null}; a UDT or tuple value of another type is converted by {@link #toStructValue(Type, Object)}, and a collection or
     * map holding driver UDT or tuple values (at any depth) for a text {@code type} ({@code String}, {@code CharSequence},
     * {@code StringBuilder}, {@code StringBuffer}) is its CQL literal (see {@link #cqlLiteral(Object)}). A map for a collection or
     * array of text ({@code List<String>}, {@code String[]}, also inside an {@code Optional}-like wrapper) is that container of the
     * one element, the map's text as a text target holds it, and for a collection or array of maps that container of the one
     * element, the map converted to the element type (see {@link #isMapAsOneElementOf(Type, Object)}). A {@code vector}
     * value ({@link CqlVector}) is converted as an array is, and for a text {@code type} is the vector's text with each element's
     * text (see {@link #textElements(Object)}). Text converted to a
     * collection or array {@code type} holding {@code ByteBuffer}s has those buffers, decoded from base64, positioned at 0.
     * @throws RuntimeException if {@code value} cannot be converted to {@code type}
     */
    private static Object toElementValue(final Type<?> type, final Object value) throws RuntimeException {
        if (value == null) {
            return null;
        }

        final Class<?> cls = type.javaType();

        if (isObjectWrapperClass(cls)) {
            return cls.isInstance(value) ? value : toWrapperValue(cls, type.elementType(), value);
        }

        if (isMapAsOneElementOf(type, value)) {
            // WHY: a map (a map column, UDT field or element) read into a collection or array of text (List<String>, String[],
            // Optional<List<String>>, a Map<String, List<String>> field map's value) reached N.convert, which holds the map as the
            // one element in its JSON text without the text rules of a String target: a blob value as "" (the bytes before the
            // buffer's position), a timestamp as epoch milliseconds, an inet or a UDT value failing the row (ParsingException).
            // The one element is the map's text as a text target of the same column holds it ({"k": "QUI="}, {'k':{a:1}}).
            // WHY: and a map read into a collection or array of maps (List<Map<String, String>>) held the one element N.convert
            // made of it, without the rules of a map property ({k=""} for a blob value); it is the map as such a property holds it.
            final List<Object> single = new ArrayList<>(1);
            single.add(toElementValue(type.elementType(), value));

            return cls.isInstance(single) ? single : N.convert(single, type);
        }

        if (value instanceof Collection || value instanceof Map) {
            if (isStructTextClass(cls) && holdsDriverStruct(value)) {
                // WHY: a list, set or map of driver UDT or tuple values for a text type (a String, CharSequence or StringBuilder
                // property, the content of an Optional<String>, an element of a List<String>, extractData's column) reached
                // N.convert, which reads the driver objects through their getters and fails (ParsingException). It is its CQL
                // literal ("[{street:'x',zip:9}]", "{'k':(1,'a')}"), as a bare UDT or tuple is its CQL text and as a UDT field map
                // of text values holds such a field. A collection whose UDTs a registered codec decoded (beans, maps) holds no
                // driver value and keeps the ordinary text conversion.
                final String literal = cqlLiteral(value);

                return cls.isInstance(literal) ? literal : N.convert(literal, type);
            }

            // A collection for a text type: the text of the collection of each element's text (see textElements), a blob's base64
            // text, an inet's address text, a timestamp's ISO-8601 text, ...
            final Object textForm = isStructTextClass(cls) ? textElements(value) : value;
            final Object converted = toContainerValue(type, textForm);

            return cls.isInstance(converted) ? converted : N.convert(converted, type);
        }

        if (cls.isInstance(value)) {
            return value;
        }

        if (isArrayContainerOf(type, value)) {
            // An array (or a vector) is converted as the driver collection of its elements (see isArrayContainerOf).
            final Object converted = toContainerValue(type, arrayElements(value));

            return cls.isInstance(converted) ? converted : N.convert(converted, type);
        }

        if (value instanceof CqlVector && cls.isArray() && cls.getComponentType().isPrimitive()) {
            // WHY: a vector for a primitive array (an int[] for a vector<float>) is the list of its elements converted, as a list
            // column's list is (N.convert truncates 1.5 to 1); N.convert of the vector itself failed (NumberFormatException).
            return decodeValue(value, cls);
        }

        if (value instanceof CqlVector && isStructTextClass(cls)) {
            // WHY: a vector for a text type is the vector's own text ("[1.5, 2.0, 3.25]", as N.convert writes it), but N.convert
            // wrote each blob element of a vector<blob> as the buffer's toString(); each element is now its text, as an element of a
            // List<String> target of the same column holds it (see textElements, which gives the vector's text).
            final Object text = textElements(value);

            return cls.isInstance(text) ? text : N.convert(text, type);
        }

        if (value instanceof UdtValue || value instanceof TupleValue) {
            return toStructValue(type, value);
        }

        if (value instanceof final ByteBuffer byteBuffer && type.isCollection()) {
            // WHY: N.convert converted a blob (ByteBuffer) for a parameterized collection type from the buffer's empty text, so a
            // List<byte[]>, List<String> or Set<String> property read from a blob column (top-level, dotted or a UDT field) became
            // null, and such an element of a list<blob> became [null]. As N.convert holds any other single value for a collection
            // type, the result is that collection of the one blob, converted to the element type by the top-level blob rules
            // (List<byte[]>: its bytes, List<String>: its base64 text, List<ByteBuffer>: the buffer, List<Long>: rejected).
            final Type<?> elementType = type.elementType();
            final List<Object> single = new ArrayList<>(1);
            single.add(elementType == null ? byteBuffer : toElementValue(elementType, byteBuffer));

            return cls.isInstance(single) ? single : N.convert(single, type);
        }

        if (isSingleElementOf(type, value)) {
            // WHY: N.convert converted a single value for a collection or object-array type without the driver-value rules: a
            // timestamp's Instant into a LocalDateTime[] or List<LocalDateTime> failed with ParsingException and a date's LocalDate
            // into a LocalDateTime[] with DateTimeParseException. As N.convert holds any other single value for such a type, the
            // result is that container of the one value, converted to the element type as a scalar property of that type is
            // (decodeValue: an Instant in the JVM default zone, a LocalDate as the start of that day, an inet as its address text).
            final List<Object> single = new ArrayList<>(1);
            single.add(toElementValue(type.elementType(), value));

            return cls.isInstance(single) ? single : N.convert(single, type);
        }

        // WHY: a scalar for a parameterized collection or map element type (a set<int> column into a List<List<Long>>
        // property) is converted to that full type, as PropInfo.setPropValue's N.convert of the whole container did before; the raw
        // class (N.convert(3, List.class)) dropped the element type and stored a List<Integer> in it. The same holds for any other
        // parameterized element type: a list<int> column into a List<Optional<Long>> held Optional values of the raw conversion
        // (Optional<String> "7") where a top-level Optional<Long> property holds an Optional<Long>. A blob keeps the blob rules.
        if (value instanceof final CharSequence text && cls != ByteBuffer.class && !cls.isInstance(value) && holdsByteBufferType(type)) {
            // WHY: text for a collection, map or array of ByteBuffers (a List<ByteBuffer>, Set<ByteBuffer> or ByteBuffer[] property
            // of a text column) is parsed by N.convert as the container's text form, whose elements it decodes from base64 into
            // buffers positioned at their limit, with nothing remaining; a ByteBuffer target itself gets a buffer positioned at 0
            // (convertValue), and so do these (see byteBuffersFromText).
            final Object fromText = byteBuffersFromText(type, text);

            if (fromText != NOT_A_WRAPPER) {
                return fromText;
            }
        }

        // WHY: nor does an inet for a parameterized text type (a Comparable<String> property): N.convert rendered "/127.0.0.1" on
        // the Dataset path where toEntity (toPropValue(Class, Object)) holds the address text.
        return !type.parameterTypes().isEmpty() && !(value instanceof ByteBuffer) && !(value instanceof InetAddress && isTextTarget(cls, value))
                ? N.convert(value, type)
                : decodeValue(value, cls);
    }

    /**
     * Converts a UDT or tuple value (one the driver decodes, not of {@code type}'s class) to {@code type}, for a column, a UDT field
     * and a collection element alike, on the {@code extractData} and {@code toEntity} paths:
     * <ul>
     * <li>a parameterized collection or an object array ({@code List<Addr>}, {@code Object[]}, {@code Map<String, Object>[]}) is
     *     that container of the value converted to its element type by these rules;</li>
     * <li>a map is a UDT's field map, keyed by (internal) field name in field order, with each field value converted to the map's
     *     value type as a collection element is; for an {@code Object} (or undeclared) value type a UDT anywhere in a field (a
     *     nested UDT at any depth, or an element, key or value of a list, set or map field; not one inside a tuple field, which is
     *     kept as the {@code TupleValue}) is its own field map (a
     *     {@code LinkedHashMap}), such a collection field being copied; for a {@code CharSequence} value type ({@code String},
     *     {@code StringBuilder}, ...), or an {@code Optional}-like wrapper of one ({@code Optional<String>},
     *     {@code Holder<String>}), a collection or map field holding a driver UDT or tuple value is its CQL literal
     *     ({@code [{a:9}]}, {@code [(1,'x')]}), formatted with the UDT value's own codec registry;</li>
     * <li>a bean is a UDT read as a {@link UDTCodec} for that class reads it (fields matched to properties by name or
     *     {@code @Column} name, each converted as a column is); a value type that merely has getters and setters (a
     *     {@code GregorianCalendar}, a {@code ByteBuffer}) is no bean here (see {@link #isStructBeanClass(Class)});</li>
     * <li>a {@code String} or {@code CharSequence} is the value's CQL text ({@code getFormattedContents()}, such as
     *     {@code {a:1,b:'x'}} or {@code (1,'x')}), and another {@code CharSequence} type ({@code StringBuilder},
     *     {@code StringBuffer}) that text converted to it;</li>
     * <li>any other type is converted by {@code N.convert}, as {@code PropInfo.setPropValue} converts it.</li>
     * </ul>
     * A tuple has no field names, so a map or bean target rejects it, as the driver 3 executor does; it reads as a
     * {@code TupleValue} (or {@code Object}) or as its CQL text.
     * @throws com.landawn.abacus.exception.ParsingException if {@code value} is a tuple and {@code type} is a map or bean type
     * @throws RuntimeException if a field value cannot be converted to its declared type
     */
    private static Object toStructValue(final Type<?> type, final Object value) throws RuntimeException {
        // WHY: N.convert reads a driver-4 UdtValue or TupleValue through its getters, so a Map property held {type=...} (on both
        // paths), a bean property an empty bean, a String property "DefaultUdtValue@..." and a List<Addr>, List<String> or
        // Map<String, Object>[] property failed with ParsingException in toEntity, while extractData kept the bare value in those
        // and in an Object[] property. Both paths now convert it here, from the field values.
        final Class<?> cls = type.javaType();

        if (((type.isCollection() && !type.parameterTypes().isEmpty()) || type.isObjectArray()) && type.elementType() != null) {
            final List<Object> single = new ArrayList<>(1);
            single.add(toElementValue(type.elementType(), value));

            return cls.isInstance(single) ? single : N.convert(single, type);
        }

        if (value instanceof final UdtValue udtValue) {
            if (Map.class.isAssignableFrom(cls)) {
                final List<Type<?>> parameterTypes = type.parameterTypes();
                final Type<?> keyType = parameterTypes.size() == 2 ? parameterTypes.get(0) : null;
                final Type<?> valueType = parameterTypes.size() == 2 ? parameterTypes.get(1) : null;
                final List<CqlIdentifier> fieldNames = udtValue.getType().getFieldNames();
                final Map<Object, Object> map = N.newLinkedHashMap(fieldNames.size());

                // WHY: for an untyped (Object) map value a nested UDT, also one inside a collection field, is its own field
                // map (untypedStructValue), as a Map<String, Object> bean property of that UDT is; left a raw UdtValue it differed from
                // the bean path and from the driver 3 executor.
                final boolean untypedValues = valueType == null || valueType.javaType() == Object.class;
                // WHY: for a text map value a collection field holding UDTs reached the String conversion with its raw
                // UdtValue elements and failed (ParsingException); it is its CQL literal ("[{a:9},{a:8}]"), as a nested UDT field is
                // ("{a:9}"). Same rule as the driver 3 executor. WHY: tuple elements (list<frozen<tuple<int, text>>>) failed
                // the same way and are formatted too ("[(1,'x')]"); the literal is formatted with the codec the value's own registry
                // has for it (CodecRegistry.DEFAULT has no codec registered by the application, so it cast the elements a
                // registered UDTCodec<Addr> decoded to UdtValue: ClassCastException), and only when the value holds a driver
                // UdtValue or TupleValue. Elements a registered codec decoded (Addr beans) take the ordinary text conversion.
                // WHY: any CharSequence value type (a StringBuilder too, as the driver 3 executor's), not only String and
                // CharSequence: a Map<String, StringBuilder> failed (ParsingException) for such a field.
                // WHY: and a wrapper of text (Optional<String>, Nullable<String>, Holder<String>, at any wrapping depth), whose
                // content is converted as a text value is: a Map<String, Optional<String>> failed the same way for such a field.
                final boolean textValues = !untypedValues && CharSequence.class.isAssignableFrom(unwrappedType(valueType).javaType());
                final List<DataType> fieldTypes = udtValue.getType().getFieldTypes();

                // Positional, as the UDTCodec map branch reads a UDT (see there).
                for (int i = 0, size = fieldNames.size(); i < size; i++) {
                    final String fieldName = fieldNames.get(i).asInternal();
                    final Object rawFieldValue = udtValue.getObject(i);
                    final Object fieldValue = untypedValues ? untypedStructValue(rawFieldValue, fieldTypes.get(i))
                            : textValues && (rawFieldValue instanceof Collection || rawFieldValue instanceof Map) && holdsDriverStruct(rawFieldValue)
                                    ? cqlLiteral(udtValue, fieldTypes.get(i), rawFieldValue)
                                    : rawFieldValue;
                    map.put(keyType == null ? fieldName : toElementValue(keyType, fieldName),
                            valueType == null ? fieldValue : toElementValue(valueType, fieldValue));
                }

                return cls.isInstance(map) ? map : N.convert(map, type);
            } else if (isStructBeanClass(cls)) {
                return structBeanBinding(udtValue.getType(), cls).read(udtValue);
            }
        } else if (Map.class.isAssignableFrom(cls) || isStructBeanClass(cls)) {
            throw new com.landawn.abacus.exception.ParsingException(
                    "Cannot convert the tuple value " + ((TupleValue) value).getFormattedContents() + " to " + ClassUtil.getCanonicalClassName(cls)
                            + ": a tuple has no field names (read it as a TupleValue or Object, or as its CQL text into a String)");
        }

        if (cls == String.class || cls == CharSequence.class) {
            return value instanceof final UdtValue udtValue ? udtValue.getFormattedContents() : ((TupleValue) value).getFormattedContents();
        } else if (CharSequence.class.isAssignableFrom(cls)) {
            // WHY: a StringBuilder or StringBuffer target read the value through its getters (ParsingException), where the
            // driver 3 executor gives the CQL text; it is that text, converted to the target as text is.
            return N.convert(value instanceof final UdtValue udtValue ? udtValue.getFormattedContents() : ((TupleValue) value).getFormattedContents(), type);
        }

        return N.convert(value, type);
    }

    // Whether a UDT is read into cls as a bean (toStructValue). WHY: Beans.isBeanClass is also true for value types that merely
    // have getters and setters (GregorianCalendar, ByteBuffer), whose abacus Type is no bean type: a UDT read into a GregorianCalendar
    // property was a "bean" Calendar of the current time (earlier versions failed the conversion). Same rule as isBeanParameter.
    private static boolean isStructBeanClass(final Class<?> cls) {
        return Beans.isBeanClass(cls) && N.typeOf(cls).isBean();
    }

    // An untyped (Object) value of a UDT field map with no raw UdtValue anywhere in it: a UDT is its field map (whose own untyped
    // fields are converted alike, so a UDT nested at any depth is one), and a collection or map whose CQL type holds a UDT (a
    // list<frozen<udt>>, set<...>, map<text, frozen<udt>>, nested collections) is a copy with its UDT elements, keys and values so
    // converted (an ArrayList, a LinkedHashSet for a set, a LinkedHashMap, in the driver's order). Any other value, including a
    // collection whose CQL type holds no UDT (not walked) and a tuple, is returned unchanged. Same rule as the driver 3 executor.
    private static Object untypedStructValue(final Object value, final DataType cqlType) {
        if (value instanceof UdtValue) {
            return toStructValue(STRUCT_FIELD_MAP_TYPE, value);
        } else if (!(value instanceof Collection || value instanceof Map) || cqlType == null || !containsUdt(cqlType)) {
            return value;
        } else if (value instanceof final Collection<?> collection) {
            final DataType elementType = cqlType instanceof final com.datastax.oss.driver.api.core.type.ListType listType ? listType.getElementType()
                    : cqlType instanceof final com.datastax.oss.driver.api.core.type.SetType setType ? setType.getElementType() : null;
            final List<Object> converted = new ArrayList<>(collection.size());

            for (final Object element : collection) {
                converted.add(untypedStructValue(element, elementType));
            }

            return value instanceof Set ? new LinkedHashSet<>(converted) : converted;
        }

        final Map<?, ?> map = (Map<?, ?>) value;
        final com.datastax.oss.driver.api.core.type.MapType mapType = cqlType instanceof final com.datastax.oss.driver.api.core.type.MapType m ? m : null;
        final Map<Object, Object> converted = N.newLinkedHashMap(map.size());

        for (final Map.Entry<?, ?> entry : map.entrySet()) {
            converted.put(untypedStructValue(entry.getKey(), mapType == null ? null : mapType.getKeyType()),
                    untypedStructValue(entry.getValue(), mapType == null ? null : mapType.getValueType()));
        }

        return converted;
    }

    // Whether the driver-decoded collection or map value holds a driver UdtValue or TupleValue element, key or value at any depth
    // (a nested collection is walked; a UDT or tuple is not).
    private static boolean holdsDriverStruct(final Object value) {
        if (value instanceof UdtValue || value instanceof TupleValue) {
            return true;
        } else if (value instanceof final Collection<?> collection) {
            for (final Object element : collection) {
                if (holdsDriverStruct(element)) {
                    return true;
                }
            }
        } else if (value instanceof final Map<?, ?> map) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (holdsDriverStruct(entry.getKey()) || holdsDriverStruct(entry.getValue())) {
                    return true;
                }
            }
        }

        return false;
    }

    // The CQL literal of the driver-decoded field value of the UDT value owner: formatted by the codec that owner's registry (the one
    // that decoded it; CodecRegistry.DEFAULT when it has none) has for the field type and the value's own element classes.
    private static String cqlLiteral(final UdtValue owner, final DataType cqlType, final Object value) {
        final CodecRegistry registry = owner.codecRegistry() == null ? CodecRegistry.DEFAULT : owner.codecRegistry();

        return registry.codecFor(cqlType, value).format(value);
    }

    // The CQL literal of value, a driver-decoded collection or map that holds a driver UdtValue or TupleValue (see
    // holdsDriverStruct) and whose CQL type is not at hand (a column, a collection element): written as the driver's list, set and
    // map codecs write one ("[a,b]", "{a,b}", "{k:v}"), each UDT or tuple value as its own CQL text and any other element as the
    // codec formats it that the registry of the first UDT or tuple value (the one that decoded it; CodecRegistry.DEFAULT when it
    // has none) selects for that element.
    private static String cqlLiteral(final Object value) {
        final Object struct = firstDriverStruct(value);
        CodecRegistry registry = struct instanceof final UdtValue udtValue ? udtValue.codecRegistry()
                : struct instanceof final TupleValue tupleValue ? tupleValue.codecRegistry() : null;

        if (registry == null) {
            registry = CodecRegistry.DEFAULT;
        }

        final StringBuilder sb = new StringBuilder();
        appendCqlLiteral(sb, value, registry);

        return sb.toString();
    }

    // WHY: the whole value used to be formatted by the codec the registry infers for it (codecFor(value)). The registry infers a
    // collection's codec from its FIRST element, and an empty one tells it nothing (it assumes a list of booleans), so a
    // list<frozen<list<frozen<udt>>>> whose first inner list is empty ([[], [{a:2}]]), or a map whose first value is an empty list,
    // failed with ClassCastException (a UdtValue cast to Boolean). Nothing is inferred for a collection now: its syntax depends on
    // its kind only, a UDT or tuple value carries its own type, and a scalar's class decides its literal form.
    private static void appendCqlLiteral(final StringBuilder sb, final Object value, final CodecRegistry registry) {
        if (value == null) {
            sb.append("NULL");
        } else if (value instanceof final UdtValue udtValue) {
            sb.append(udtValue.getFormattedContents());
        } else if (value instanceof final TupleValue tupleValue) {
            sb.append(tupleValue.getFormattedContents());
        } else if (value instanceof final Map<?, ?> map) {
            sb.append('{');
            boolean first = true;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (first) {
                    first = false;
                } else {
                    sb.append(',');
                }

                appendCqlLiteral(sb, entry.getKey(), registry);
                sb.append(':');
                appendCqlLiteral(sb, entry.getValue(), registry);
            }

            sb.append('}');
        } else if (value instanceof final Collection<?> collection) {
            sb.append(value instanceof Set ? '{' : '[');
            boolean first = true;

            for (final Object element : collection) {
                if (first) {
                    first = false;
                } else {
                    sb.append(',');
                }

                appendCqlLiteral(sb, element, registry);
            }

            sb.append(value instanceof Set ? '}' : ']');
        } else {
            sb.append(registry.codecFor(value).format(value));
        }
    }

    // The first driver UdtValue or TupleValue in value (see holdsDriverStruct), or null when it holds none.
    private static Object firstDriverStruct(final Object value) {
        if (value instanceof UdtValue || value instanceof TupleValue) {
            return value;
        } else if (value instanceof final Collection<?> collection) {
            for (final Object element : collection) {
                final Object struct = firstDriverStruct(element);

                if (struct != null) {
                    return struct;
                }
            }
        } else if (value instanceof final Map<?, ?> map) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                Object struct = firstDriverStruct(entry.getKey());

                if (struct == null) {
                    struct = firstDriverStruct(entry.getValue());
                }

                if (struct != null) {
                    return struct;
                }
            }
        }

        return null;
    }

    // type with its Optional-like wrappers (java.util.Optional, u.Optional, u.Nullable, Holder) removed: the declared type of the
    // content they hold, or the wrapper type itself where it declares none (a raw Optional).
    private static Type<?> unwrappedType(final Type<?> type) {
        Type<?> result = type;

        while (isObjectWrapperClass(result.javaType()) && result.elementType() != null && result.elementType() != result) {
            result = result.elementType();
        }

        return result;
    }

    // Whether cqlType is a UDT or a collection holding one (at any depth). A tuple is not walked: its values stay as decoded.
    private static boolean containsUdt(final DataType cqlType) {
        if (cqlType instanceof UserDefinedType) {
            return true;
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.ListType listType) {
            return containsUdt(listType.getElementType());
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.SetType setType) {
            return containsUdt(setType.getElementType());
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.MapType mapType) {
            return containsUdt(mapType.getKeyType()) || containsUdt(mapType.getValueType());
        }

        return false;
    }

    private static final Type<?> STRUCT_FIELD_MAP_TYPE = com.landawn.abacus.type.TypeFactory.getType("Map<String, Object>");

    // UdtBeanBinding per (bean class, UDT field names) for toStructValue, which reads a UDT into a bean as a UDTCodec does; the
    // binding resolves the field-to-property mapping once. A lookup is by bean class, then by the user type's field-name list, in
    // an immutable HashMap that a miss replaces (copy on write). Bounded: cleared when it holds more than
    // STRUCT_BEAN_BINDING_POOL_LIMIT bindings.
    // WHY: this cache held a UDTCodec keyed by (and holding) the driver's UserDefinedType, whose AttachmentPoint is the
    // session's driver context, so the static cache kept every closed session's context reachable (up to the limit). Reading a
    // UDT into a bean needs only its field names (the value itself carries its type and codec registry), so only those are kept.
    private static final Map<Class<?>, Map<List<CqlIdentifier>, UdtBeanBinding>> structBeanBindingPool = new java.util.concurrent.ConcurrentHashMap<>();
    private static final int STRUCT_BEAN_BINDING_POOL_LIMIT = 1024;
    private static int structBeanBindingCount; // guarded by structBeanBindingPool

    private static UdtBeanBinding structBeanBinding(final UserDefinedType userType, final Class<?> beanClass) {
        final List<CqlIdentifier> fieldIds = userType.getFieldNames();
        final Map<List<CqlIdentifier>, UdtBeanBinding> byFields = structBeanBindingPool.get(beanClass);
        final UdtBeanBinding binding = byFields == null ? null : byFields.get(fieldIds);

        if (binding != null) {
            return binding;
        }

        synchronized (structBeanBindingPool) {
            if (structBeanBindingCount >= STRUCT_BEAN_BINDING_POOL_LIMIT) {
                structBeanBindingPool.clear();
                structBeanBindingCount = 0;
            }

            final Map<List<CqlIdentifier>, UdtBeanBinding> current = structBeanBindingPool.get(beanClass);
            UdtBeanBinding result = current == null ? null : current.get(fieldIds);

            if (result == null) {
                final List<CqlIdentifier> key = List.copyOf(fieldIds); // the driver's list is not ours to keep
                result = new UdtBeanBinding(beanClass, key.stream().map(CqlIdentifier::asInternal).toList());
                final Map<List<CqlIdentifier>, UdtBeanBinding> copy = current == null ? new HashMap<>() : new HashMap<>(current);
                copy.put(key, result);
                structBeanBindingPool.put(beanClass, copy);
                structBeanBindingCount++;
            }

            return result;
        }
    }

    /**
     * The binding of a UDT's fields (by name, in field order) to the properties of a bean class, and the reading of a UDT value
     * into such a bean, as {@link UDTCodec} reads one. Session-independent: it holds no driver type or context.
     */
    private static final class UdtBeanBinding {
        private final Class<?> beanClass;
        private final List<String> fieldNames;

        // The property bound to each field (null where none), resolved against one BeanInfo instance. Published through an
        // immutable record (a benign race only repeats the identical resolution); redone if ParserUtil hands out a different
        // (refreshed) BeanInfo.
        private volatile UdtBeanFields beanFields;

        private record UdtBeanFields(BeanInfo beanInfo, PropInfo[] propInfos) {
        }

        UdtBeanBinding(final Class<?> beanClass, final List<String> fieldNames) {
            this.beanClass = beanClass;
            this.fieldNames = fieldNames;
        }

        PropInfo[] propInfos(final BeanInfo beanInfo) {
            UdtBeanFields result = beanFields;

            if (result == null || result.beanInfo() != beanInfo) {
                final Map<String, String> columnToPropNameMap = QueryUtil.columnToPropNameMap(beanClass);
                final PropInfo[] propInfos = new PropInfo[fieldNames.size()];
                PropInfo propInfo = null;
                String fieldName = null;

                for (int i = 0; i < propInfos.length; i++) {
                    fieldName = fieldNames.get(i);
                    propInfo = beanInfo.getPropInfo(fieldName);

                    if (propInfo == null) {
                        final String propName = columnToPropNameMap.get(fieldName);
                        propInfo = propName == null ? null : beanInfo.getPropInfo(propName);
                    }

                    propInfos[i] = propInfo;
                }

                result = new UdtBeanFields(beanInfo, propInfos);
                beanFields = result;
            }

            return result.propInfos();
        }

        /**
         * Reads {@code udtValue} (of a user type with this binding's field names) into a new bean.
         * @throws RuntimeException if reading a UDT field, creating the bean, or assigning a property fails
         */
        Object read(final UdtValue udtValue) throws RuntimeException {
            final BeanInfo beanInfo = ParserUtil.getBeanInfo(beanClass);
            final PropInfo[] propInfos = propInfos(beanInfo);
            final Object targetBean = beanInfo.createBeanResult();
            PropInfo propInfo = null;

            for (int i = 0; i < propInfos.length; i++) {
                propInfo = propInfos[i];

                if (propInfo != null && !isReadOnlyProperty(propInfo)) {
                    // Read by position: the driver's getObject(String) treats the name as CQL (case-insensitive unless quoted), so
                    // of two fields differing only by case both would read the first one's value.
                    propInfo.setPropValue(targetBean, toPropValue(propInfo, udtValue.getObject(i)));
                }
            }

            return beanInfo.finishBeanResult(targetBean);
        }
    }

    // Whether value is a single driver value that toElementValue converts as the one element of type, a parameterized collection or
    // an object array: not a container, a blob (which keeps the blob rules), text (which N.convert parses as the container's text
    // form, a text column holding "[1, 2]" into a List<Integer>) or a UDT or tuple value (toStructValue, which applies the same rule).
    // WHY: nor an array that is a container of type's elements (see isArrayContainerOf). A byte[] (a blob a registered codec
    // decoded to byte[]: a custom type's codec, or the elements of a collection codec; the driver decodes a blob column or field
    // itself, as a ByteBuffer) stays the one element, as a ByteBuffer blob is: List<byte[]> [[1, 2]], List<ByteBuffer> [its
    // buffer], List<String> [its base64 text] (see decodeValue); so does an array of the element type itself (an int[] for a
    // List<int[]>: [[1, 2]]). A vector is a container too (see isArrayContainerOf).
    private static boolean isSingleElementOf(final Type<?> type, final Object value) {
        return value != null && type != null && ((type.isCollection() && !type.parameterTypes().isEmpty()) || type.isObjectArray())
                && type.elementType() != null && !(value instanceof Collection) && !(value instanceof Map) && !(value instanceof CharSequence)
                && !(value instanceof ByteBuffer) && !(value instanceof UdtValue) && !(value instanceof TupleValue) && !isArrayContainerOf(type, value)
                && !type.javaType().isInstance(value);
    }

    // Whether value is an array (a driver value a registered array codec decoded, such as an int[] or String[] for a list<int> or
    // list<text> column, ExtraTypeCodecs.INT_LIST_TO_ARRAY) that toElementValue converts as the container it is, for type, a
    // parameterized collection or an object array it is not already an instance of. A byte[] is a blob (see isSingleElementOf).
    // WHY: such an array was taken for the one element of the collection (an int[] {1, 2} into a List<Integer> became the
    // element "[1, 2]", NumberFormatException; a String[] into a List<String> became [[a, b]]); converted by N.convert alone, as earlier versions
    // did, its elements would miss the CQL element rules a driver collection gets (an Instant[] of timestamps into a
    // List<LocalDateTime> failed with ParsingException where a list<timestamp> converts in the JVM default zone). It is boxed to a
    // List (arrayElements) and converted as a driver collection is (toContainerValue): [1, 2], [a, b], the local date-times.
    // WHY: not when the element type is itself an array type the value is an instance of (an int[] for a List<int[]>, a
    // String[] for a List<String[]>): that array is the one element (isSingleElementOf), [[1, 2]], not split into [[1], [2]]. A
    // non-array element type the array happens to be an instance of (Object, for a List<Object>) keeps the element-wise rule: [a, b].
    // WHY: a vector (CqlVector, the driver's value of a Cassandra 5 vector<...> column) is a container the same way. It is an
    // Iterable but no Collection, so it was taken for the one element: a vector<float, 3> into a List<Float>, Float[],
    // Set<Float> or Optional<List<Float>> failed with NumberFormatException ("[1.5, 2.0, 3.25]" as a Float) and a List<String>
    // held that text as its one element, where earlier versions (PropInfo.setPropValue's N.convert, which iterates it) read its
    // elements. An element type that is itself a vector or an Iterable the vector is an instance of keeps it as the one element.
    private static boolean isArrayContainerOf(final Type<?> type, final Object value) {
        return (isNonByteArray(value) || value instanceof CqlVector) && type != null
                && ((type.isCollection() && !type.parameterTypes().isEmpty()) || type.isObjectArray()) && type.elementType() != null
                && !type.javaType().isInstance(value)
                && !((type.elementType().javaType().isArray() || Iterable.class.isAssignableFrom(type.elementType().javaType()))
                        && type.elementType().javaType().isInstance(value));
    }

    private static boolean isNonByteArray(final Object value) {
        return value != null && value.getClass().isArray() && !(value instanceof byte[]);
    }

    // Whether value is a map (a map column, UDT field, element, key or value) that toElementValue reads into type as the one
    // element of that container, converted to the element type: type is a parameterized collection or an object array whose
    // element type, with its Optional-like wrappers removed (see unwrappedType), is a text class (List<String>, Set<CharSequence>,
    // String[], List<Optional<String>>) or a map type (List<Map<String, String>>, Map[]). That is the shape N.convert gave such a
    // target (the map as its one element), now with the map's own rules: its text as a text target holds it (a blob value's
    // base64 text, a timestamp's ISO-8601 text; see textElements), or the map as a map property of that type holds it.
    private static boolean isMapAsOneElementOf(final Type<?> type, final Object value) {
        if (!(value instanceof Map) || type == null || !((type.isCollection() && !type.parameterTypes().isEmpty()) || type.isObjectArray())
                || type.elementType() == null) {
            return false;
        }

        final Type<?> elementType = unwrappedType(type.elementType());

        return isStructTextClass(elementType.javaType()) || elementType.isMap();
    }

    // The elements of an array, primitive ones boxed, or of a vector, as a new List.
    private static List<Object> arrayElements(final Object array) {
        if (array instanceof final CqlVector<?> vector) {
            final List<Object> elements = new ArrayList<>(vector.size());

            for (final Object element : vector) {
                elements.add(element);
            }

            return elements;
        }

        final int length = java.lang.reflect.Array.getLength(array);
        final List<Object> elements = new ArrayList<>(length);

        for (int i = 0; i < length; i++) {
            elements.add(java.lang.reflect.Array.get(array, i));
        }

        return elements;
    }

    /**
     * Converts a column value for storage in an array row whose component type is {@code componentType}. A typed array
     * (e.g. {@code String[]}) otherwise rejects a driver value of another type with {@link ArrayStoreException}.
     * @throws RuntimeException if {@code value} cannot be converted to {@code componentType}
     */
    private static Object toArrayElement(final Object value, final Class<?> componentType) throws RuntimeException {
        return value == null || componentType.isInstance(value) ? value : decodeValue(value, componentType);
    }

    private static Object toArrayElement(final Row row, final Class<?> componentType) throws RuntimeException {
        if (componentType != Object.class && componentType.isInstance(row)) {
            return row;
        }

        // Object[] retains the established nested-row flattening; typed arrays require their own component type.
        if (componentType == Object.class) {
            return readRow(Object[].class, row);
        }

        return readRow(componentType, row);
    }

    /**
     * @throws IllegalArgumentException if {@code rowClass} is a single-value type and the row does not have exactly one column
     * @throws RuntimeException if reading or converting a column, creating the target object, or assigning a bean property fails
     */
    @SuppressWarnings({ "rawtypes", "null" })
    private static <T> T readRow(final Class<T> rowClass, final Row row) throws IllegalArgumentException, RuntimeException {
        if (row == null) {
            return rowClass == null ? null : N.defaultValueOf(rowClass);
        }

        // WHY: a raw-row class (Row.class, Object.class or another supertype of Row) is the row itself, as toList documents and
        // returns (resultSet.all()). This path read such a class as a single-value type: a one-column row gave its column value
        // (for Row.class, that value converted to Row), not the row toList gives, and a wider row failed with
        // IllegalArgumentException.
        if (rowClass != null && rowClass.isAssignableFrom(Row.class)) {
            return (T) row;
        }

        final Type<?> rowType = rowClass == null ? null : N.typeOf(rowClass);
        final ColumnDefinitions columnDefinitions = row.getColumnDefinitions();
        final int columnCount = columnDefinitions.size();
        Object res = null;
        Object value = null;

        if (rowType == null || rowType.isObjectArray()) {
            final Class<?> componentType = rowClass == null ? Object.class : rowClass.getComponentType();
            final Object[] a = rowClass == null ? new Object[columnCount] : N.newArray(componentType, columnCount);

            for (int i = 0; i < columnCount; i++) {
                value = row.getObject(i);

                if (value instanceof Row) {
                    a[i] = toArrayElement((Row) value, componentType);
                } else {
                    a[i] = toArrayElement(value, componentType);
                }
            }

            res = a;
        } else if (rowType.isCollection()) {
            final Collection<Object> c = newRowCollection(rowClass, columnCount);

            for (int i = 0; i < columnCount; i++) {
                value = row.getObject(i);

                // A nested row is added as its List through addRowValue too: a sorted row class (TreeSet) rejects that List
                // with a bare ClassCastException that did not name the column.
                addRowValue(c, "Column", columnDefinitions.get(i).getName().asInternal(), value instanceof Row ? readRow(List.class, (Row) value) : value);
            }

            res = asRowClass(c, rowClass);
        } else if (rowType.isMap()) {
            res = asRowClass(toMap(row, IntFunctions.ofMap((Class<Map>) rowClass)), rowClass);
        } else if (rowType.isBean()) {
            res = toEntity(row, rowClass);
        } else if (columnCount == 1) {
            value = row.getObject(0);

            // A NULL column goes through decodeValue like createRowMapper's: a primitive class token yields its default.
            if (value != null && rowClass.isAssignableFrom(value.getClass())) {
                res = value;
            } else {
                res = decodeValue(value, rowClass);
            }

        } else {
            throw new IllegalArgumentException("Column count must be 1 to map a row to the single-value type: " + ClassUtil.getCanonicalClassName(rowClass)
                    + ", but the row has " + columnCount + " columns");
        }

        return (T) res;
    }

    /**
     * Returns the filled collection or map {@code filled} as an instance of {@code rowClass}: itself when it already is one, and
     * otherwise a copy converted by {@code N.convert} (an immutable class such as {@code ImmutableMap} or {@code ImmutableList}).
     * @throws RuntimeException if {@code filled} cannot be converted to {@code rowClass}
     */
    @SuppressWarnings("unchecked")
    private static <T> T asRowClass(final Object filled, final Class<T> rowClass) throws RuntimeException {
        // WHY: N.newCollection and IntFunctions.ofMap create a mutable stand-in (ArrayList, HashSet, HashMap, TreeMap) for an immutable
        // abacus class (ImmutableList, ImmutableSet, ImmutableMap, ImmutableSortedMap), so toList/list/stream/findFirst(ImmutableMap.class,
        // ...) returned a HashMap typed as an ImmutableMap (heap pollution: ClassCastException only where the caller used a row), and
        // a UDTCodec for such a class decoded to an ArrayList or HashMap. N.convert wraps the filled container, values kept; a class
        // that cannot be created (ImmutableBiMap) still fails before any value is read, as before. A stand-in that N.convert cannot
        // turn into the row class (an EnumMap row class, whose keys must be enums, or an AbstractQueue) now fails with
        // IllegalArgumentException instead of being returned as a row of another class (a HashMap or LinkedList).
        return rowClass.isInstance(filled) ? (T) filled : N.convert(filled, rowClass);
    }

    /**
     * Whether a row's {@link ColumnDefinitions} have the columns a row mapper (or {@link #extractData(ResultSet, Class)}) resolved
     * from {@code columnDefinitions}: the same instance, or one with the same column names and types in the same order.
     *
     * <p>WHY: driver 4 builds new definitions for every response that carries result metadata
     * ({@code Conversions.getResultDefinitions}), so each later page of a non-prepared statement (and of a prepared one after a
     * schema change) holds an equal but distinct instance, and an identity check alone sent every row of page 2 onwards to the
     * slower per-row path. A distinct instance is compared once and remembered while its rows follow, so a page costs one
     * comparison, not one per row. The remembered instance is a plain field: a mapper shared across threads at worst compares a
     * page again (a reference write is atomic, and the definitions are immutable).</p>
     */
    private static final class SameColumns {
        private final ColumnDefinitions columnDefinitions;
        private ColumnDefinitions lastEquivalent;

        SameColumns(final ColumnDefinitions columnDefinitions) {
            this.columnDefinitions = columnDefinitions;
        }

        boolean test(final ColumnDefinitions other) {
            if (other == columnDefinitions || other == lastEquivalent) {
                return true;
            } else if (other == null) {
                return false;
            }

            final int size = columnDefinitions.size();

            if (other.size() != size) {
                return false;
            }

            for (int i = 0; i < size; i++) {
                final ColumnDefinition expected = columnDefinitions.get(i);
                final ColumnDefinition actual = other.get(i);

                if (expected == null || actual == null || !N.equals(expected.getName(), actual.getName()) || !N.equals(expected.getType(), actual.getType())) {
                    return false;
                }
            }

            lastEquivalent = other;

            return true;
        }
    }

    /**
     * @throws IllegalArgumentException if {@code rowClass} is a single-value type and the result does not have exactly one column
     */
    @SuppressWarnings("rawtypes")
    private static <T> Function<Row, T> createRowMapper(final Class<T> rowClass, final ColumnDefinitions columnDefinitions) throws IllegalArgumentException {
        // A raw-row class (Row.class, Object.class or another supertype of Row) maps a row to itself: see readRow.
        if (rowClass != null && rowClass.isAssignableFrom(Row.class)) {
            return row -> (T) row;
        }

        final Type<?> rowType = rowClass == null ? null : N.typeOf(rowClass);
        final int columnCount = columnDefinitions.size();
        // Every branch below resolves its columns (count, names, properties) once from these definitions; a row whose own
        // definitions have other columns is read by the per-row path instead (see SameColumns).
        final SameColumns sameColumns = new SameColumns(columnDefinitions);

        Function<Row, T> mapper = null;

        if (rowType == null || rowType.isObjectArray()) {
            final Class<?> componentType = rowClass == null ? Object.class : rowClass.getComponentType();

            mapper = row -> {
                // WHY: columnCount comes from the first row's ColumnDefinitions; a row with other columns (see the Map branch)
                // and fewer of them failed with IndexOutOfBoundsException, and one with more lost its trailing columns. Such a row
                // is read by readRow from its own definitions.
                if (!sameColumns.test(row.getColumnDefinitions())) {
                    return readRow(rowClass, row);
                }

                final Object[] a = N.newArray(componentType, columnCount);
                Object value = null;

                for (int i = 0; i < columnCount; i++) {
                    value = row.getObject(i);

                    if (value instanceof Row) {
                        a[i] = toArrayElement((Row) value, componentType);
                    } else {
                        a[i] = toArrayElement(value, componentType);
                    }
                }

                return (T) a;
            };

        } else if (rowType.isCollection()) {
            final String[] columnNames = new String[columnCount];

            for (int i = 0; i < columnCount; i++) {
                columnNames[i] = columnDefinitions.get(i).getName().asInternal();
            }

            mapper = row -> {
                // Other columns: read by its own definitions (see the object-array branch).
                if (!sameColumns.test(row.getColumnDefinitions())) {
                    return readRow(rowClass, row);
                }

                final Collection<Object> c = newRowCollection(rowClass, columnCount);
                Object value = null;

                for (int i = 0; i < columnCount; i++) {
                    value = row.getObject(i);

                    // A nested row's List goes through addRowValue as well (see readRow).
                    addRowValue(c, "Column", columnNames[i], value instanceof Row ? readRow(List.class, (Row) value) : value);
                }

                return asRowClass(c, rowClass);
            };
        } else if (rowType.isMap()) {
            // WHY: the factory is resolved at the first row, not here: IntFunctions.ofMap throws for a Map class it cannot create
            // (SequencedMap, an abstract AbstractMap subclass, ImmutableBiMap), and this mapper is built before the rows are
            // looked at, so toList/list of such a class failed for an EMPTY result too, which has no row to create a map for
            // (earlier versions resolved the factory per row and returned an empty list).
            final IntFunction<Map<String, Object>> mapSupplier = lazyMapSupplier((Class) rowClass);
            final String[] columnNames = new String[columnCount];

            for (int i = 0; i < columnCount; i++) {
                columnNames[i] = columnDefinitions.get(i).getName().asInternal();
            }

            mapper = row -> {
                N.checkArgNotNull(row, cs.row);

                // WHY: columnNames were resolved by column index from the first row's ColumnDefinitions, so a row with other
                // columns (the mapper reused for another result set, or a page whose metadata changed after a schema change) put its
                // values under the wrong names ({name=2, id=Grace}) or failed with IndexOutOfBoundsException when it has fewer
                // columns. Map it by its own column names (toMap), as the bean mapper below does.
                if (!sameColumns.test(row.getColumnDefinitions())) {
                    return asRowClass(toMap(row, mapSupplier), rowClass);
                }

                final Map<String, Object> map = mapSupplier.apply(columnCount);
                Object propValue = null;

                for (int i = 0; i < columnCount; i++) {
                    propValue = row.getObject(i);

                    if (propValue instanceof Row) {
                        putRowValue(map, "Column", columnNames[i], toMap((Row) propValue, mapSupplier));
                    } else {
                        putRowValue(map, "Column", columnNames[i], propValue);
                    }
                }

                return asRowClass(map, rowClass);
            };
        } else if (rowType.isBean()) {
            final BeanInfo entityInfo = ParserUtil.getBeanInfo(rowClass);
            final Map<String, String> column2FieldNameMap = QueryUtil.columnToPropNameMap(rowClass);
            final PropInfo[] propInfos = new PropInfo[columnCount];
            @SuppressWarnings("unchecked")
            final List<PropInfo>[] dottedChains = new List[columnCount];
            final String[] dottedNames = new String[columnCount];

            for (int i = 0; i < columnCount; i++) {
                String propName = columnDefinitions.get(i).getName().asInternal();
                PropInfo propInfo = entityInfo.getPropInfo(propName);
                String fieldName = null;

                if (propInfo == null && (fieldName = column2FieldNameMap.get(propName)) != null) {
                    propName = fieldName;
                    propInfo = entityInfo.getPropInfo(propName);
                }

                if (propInfo != null) {
                    propInfos[i] = isReadOnlyProperty(propInfo) ? null : propInfo;
                } else if (propName != null && propName.indexOf(SK._PERIOD) > 0) { //NOSONAR
                    dottedChains[i] = entityInfo.getPropInfoChain(propName);
                    dottedNames[i] = propName;
                }
            }

            mapper = row -> {
                N.checkArgNotNull(row, cs.row);

                // WHY: propInfos/dottedChains were resolved by column index from the first row's ColumnDefinitions. A row with
                // other columns (the mapper reused for another result set, or a page whose metadata changed after a schema change)
                // may hold other columns at those indexes, so map it by its own column names instead.
                if (!sameColumns.test(row.getColumnDefinitions())) {
                    return toEntity(row, rowClass);
                }

                final Object entity = entityInfo.createBeanResult();
                final Map<PropInfo, Object> builderIntermediates = newBuilderIntermediates(entityInfo, entity);
                PropInfo propInfo = null;
                Object propValue = null;
                Class<?> parameterType = null;

                for (int i = 0; i < columnCount; i++) {
                    propInfo = propInfos[i];

                    if (propInfo != null) {
                        propValue = row.getObject(i);
                        parameterType = propInfo.clazz;

                        if ((propValue == null || parameterType.isAssignableFrom(propValue.getClass())) || !(propValue instanceof Row)) {
                            propInfo.setPropValue(entity, toPropValue(propInfo, propValue));
                        } else {
                            propInfo.setPropValue(entity, readRow(parameterType, (Row) propValue));
                        }
                    } else if (dottedChains[i] != null) {
                        propValue = row.getObject(i);
                        final List<PropInfo> chain = dottedChains[i];
                        final Object nestedValue = toNestedPropValue(chain, propValue);
                        final PropInfo leaf = chain.isEmpty() ? null : chain.get(chain.size() - 1);

                        if (leaf == null || isReadOnlyProperty(leaf) || !setDottedPathValue(entity, chain, nestedValue, builderIntermediates)) {
                            entityInfo.setPropValue(entity, dottedNames[i], nestedValue, true);
                        }
                    }
                }

                return entityInfo.finishBeanResult(entity);
            };
        } else if (columnCount == 1) {
            mapper = row -> {
                // Other columns (see the object-array branch): readRow checks the row's own column count, so a wider row fails
                // with IllegalArgumentException instead of being read as its first column.
                if (!sameColumns.test(row.getColumnDefinitions())) {
                    return readRow(rowClass, row);
                }

                final Object value = row.getObject(0);
                // Codec results may vary by row. In particular, NULL still needs the target's default after an
                // assignable Optional-like value; caching the first value's assignability bypassed that conversion.
                return rowClass.isInstance(value) ? (T) value : decodeValue(value, rowClass);
            };
        } else {
            throw new IllegalArgumentException("Column count must be 1 to map a row to the single-value type: " + ClassUtil.getCanonicalClassName(rowClass)
                    + ", but the row has " + columnCount + " columns");
        }

        return mapper;
    }

    // IntFunctions.ofMap(rowClass), resolved when the first map is created and then reused. The unsynchronized field is a benign
    // race: threads sharing a mapper at worst resolve the same factory twice.
    private static IntFunction<Map<String, Object>> lazyMapSupplier(final Class<? extends Map<String, Object>> rowClass) {
        return new IntFunction<>() {
            private IntFunction<? extends Map<String, Object>> supplier;

            @Override
            public Map<String, Object> apply(final int size) {
                IntFunction<? extends Map<String, Object>> result = supplier;

                if (result == null) {
                    result = IntFunctions.ofMap(rowClass);
                    supplier = result;
                }

                return result.apply(size);
            }
        };
    }

    /**
     * Retrieves at most one entity matching the given WHERE condition (the "get-typed" contract).
     *
     * <p>Builds a {@code SELECT} that requests the matching row with {@code LIMIT 2} (so a duplicate
     * match can be detected) and maps the result to an instance of {@code targetClass}. If no row
     * matches, returns {@code null}. If two or more rows match, a {@link DuplicateResultException}
     * is thrown.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Find user by email (selecting all properties)
     * User user = executor.gett(User.class, null, Filters.eq("email", email)); // returns the single matching User, or null if none
     *
     * // Select only specific properties
     * User partial = executor.gett(User.class, Arrays.asList("id", "name"), Filters.eq("id", userId)); // only id and name populated
     *
     * // If more than one row matches the condition:
     * executor.gett(User.class, null, Filters.eq("status", "active")); // throws DuplicateResultException when >1 match
     * }</pre>
     *
     * @param <T> the type of the entity to retrieve
     * @param targetClass the entity class to map the result row to
     * @param selectPropNames the property names to select, or {@code null} to select all entity properties
     * @param whereClause the WHERE condition
     * @return an instance of {@code targetClass} populated with data from the single matching row,
     *         or {@code null} when no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped, {@code whereClause}
     *         contains a relation unsupported by CQL, or a condition value is rejected when converted to its column's type, or is a date
     *         (bare, wrapped, or in a list, set or map of dates) outside the range of a CQL {@code date} (see <i>Number and
     *         Blob Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if more than one row matches the WHERE condition
     * @throws IllegalStateException if {@code whereClause} already carries a {@code LIMIT} (this method appends its own {@code LIMIT 2};
     *         see <i>Row Limits</i> in {@link CassandraExecutorBase})
     */
    @Override
    public <T> T gett(final Class<T> targetClass, final Collection<String> selectPropNames, final Condition whereClause)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        final SP cp = prepareQuery(targetClass, selectPropNames, whereClause, 2);
        final ResultSet resultSet = execute(cp);
        return fetchOnlyOne(targetClass, resultSet);
    }

    /**
     * Executes the given CQL query and returns the first column of the first row converted to
     * {@code valueClass}.
     *
     * <p>This method is designed for queries that return a single column and a single row, such as
     * aggregate functions ({@code COUNT}, {@code SUM}, {@code MAX}, ...) or lookup queries that are
     * expected to return at most one value. Parameters bind as described under <i>Parameter Binding</i> in {@link CassandraExecutorBase};
     * only the first column of the first row of the {@code ResultSet} is consumed.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Nullable.empty()} is returned <i>only</i> when the
     * query produces no rows. If a row exists but the column is {@code NULL}, a wrapper or other reference
     * {@code valueClass} yields a <i>present-but-null</i> {@code Nullable} ({@code Nullable.of(null)}).
     * A primitive class token yields the primitive default (for example, {@code int.class} yields
     * {@code Nullable.of(0)}), and a type whose default is not {@code null}, such as {@code Optional},
     * {@code Nullable} or {@code OptionalInt}, yields its empty value (for example, {@code Optional.class} yields
     * {@code Nullable.of(Optional.empty())}). Use a wrapper class such as {@code Integer.class} to preserve {@code NULL}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<Long> userCount = executor.queryForSingleValue(
     *     Long.class, "SELECT count(*) FROM users"); // present Nullable holding the count
     *
     * // No rows matched -> Nullable.empty()
     * Nullable<String> userName = executor.queryForSingleValue(
     *     String.class, "SELECT name FROM users WHERE id = ?", unknownId); // returns Nullable.empty() when no row matches
     *
     * // Row matched but column is NULL -> present-but-null (NOT empty)
     * Nullable<String> nick = executor.queryForSingleValue(
     *     String.class, "SELECT nickname FROM users WHERE id = ?", userId); // Nullable.of(null) when the row exists but column is NULL
     * }</pre>
     *
     * @param <V> the type of the single result value to be returned
     * @param valueClass the Java class the column value is converted to (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Nullable<V>} holding the converted column value (for a {@code NULL} column, the default
     *         value of {@code valueClass}: the primitive default, the empty value of an {@code Optional}-like type, or {@code null})
     *         when at least one row is returned; {@code Nullable.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the
     *         range of a CQL {@code date} (see <i>Number and Blob Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @see #queryForSingleNonNull(Class, String, Object...)
     */
    @Override
    public <V> Nullable<V> queryForSingleValue(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(valueClass, cs.valueClass);

        final ResultSet resultSet = execute(query, parameters);
        final Row row = resultSet.one();

        // Mapped outside the positional-SP scope (see withoutPositionalSpParameters): a codec, converter or setter calling this
        // executor binds its own parameters as usual.
        return row == null ? (Nullable<V>) Nullable.empty() : Nullable.of(withoutPositionalSpParameters(() -> decodeValue(row.getObject(0), valueClass)));
    }

    /**
     * Executes the given CQL query and returns the first column of the first row converted to
     * {@code valueClass}, wrapped in an {@link Optional} that is guaranteed to be non-null when present.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in {@link CassandraExecutorBase}.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is returned, the converted column value is wrapped in the
     * {@code Optional} via {@link Optional#of(Object)}, which does not accept a null payload. If
     * conversion to {@code valueClass} yields {@code null},
     * this method throws {@link NullPointerException} rather than returning {@code Optional.empty()}.
     * A {@code NULL} column maps to the default value of {@code valueClass}: the primitive default for a primitive
     * class token (for example, {@code int.class} yields {@code Optional.of(0)}), an empty value for a type whose
     * default is not {@code null} such as {@code Optional}, {@code Nullable} or {@code OptionalInt} (for example,
     * {@code Optional.class} yields {@code Optional.of(Optional.empty())}), and {@code null} for a wrapper or other
     * reference type, which causes the exception.
     * Use {@link #queryForSingleValue(Class, String, Object...)} (which returns {@link Nullable})
     * with a wrapper or other reference target whose default is {@code null} (not an {@code Optional}-like type) to preserve {@code NULL}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<Long> activeUsers = executor.queryForSingleNonNull(
     *     Long.class, "SELECT count(*) FROM users WHERE status = 'active'"); // present Optional holding the count
     *
     * Optional<String> email = executor.queryForSingleNonNull(
     *     String.class, "SELECT email FROM users WHERE id = ?", userId); // present Optional holding the email
     *
     * // No rows matched -> Optional.empty()
     * Optional<String> none = executor.queryForSingleNonNull(
     *     String.class, "SELECT email FROM users WHERE id = ?", unknownId); // returns Optional.empty() when no row matches
     *
     * // Row matched but column is NULL -> throws (Optional cannot hold null)
     * executor.queryForSingleNonNull(String.class,
     *     "SELECT nickname FROM users WHERE id = ?", userId); // throws NullPointerException when the matched value is NULL
     * }</pre>
     *
     * @param <V> the type of the single result value to be returned
     * @param valueClass the Java class the column value is converted to (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Optional<V>} holding the converted non-null value when at least
     *         one row is returned; {@code Optional.empty()} when the query
     *         returns no rows
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the
     *         range of a CQL {@code date} (see <i>Number and Blob Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws NullPointerException if a row is returned but the converted column value is
     *         {@code null}, because {@link Optional#of(Object)} rejects a null payload
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Override
    public <V> Optional<V> queryForSingleNonNull(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(valueClass, cs.valueClass);

        final ResultSet resultSet = execute(query, parameters);
        final Row row = resultSet.one();

        // Mapped outside the positional-SP scope (see queryForSingleValue).
        return row == null ? (Optional<V>) Optional.empty() : Optional.of(withoutPositionalSpParameters(() -> decodeValue(row.getObject(0), valueClass)));
    }

    /**
     * Executes the given CQL query and returns the first row mapped to an instance of {@code targetClass}.
     *
     * <p>Only the first row of the {@code ResultSet} is read; remaining rows are ignored. Parameters bind as
     * described under <i>Parameter Binding</i> in {@link CassandraExecutorBase}.</p>
     *
     * <p>{@code targetClass} can be:</p>
     * <ul>
     * <li><strong>Entity class:</strong> A POJO with getter/setter methods matching column names</li>
     * <li><strong>{@code Map.class}:</strong> Results mapped to a {@code Map<String, Object>}</li>
     * <li><strong>Collection class:</strong> Results mapped to {@code List}, {@code Set}, ...</li>
     * <li><strong>Object array class:</strong> Results mapped to {@code Object[]} or typed object arrays, one element per
     *     column (a primitive array class such as {@code long[]} is a single-value type read from one column)</li>
     * <li><strong>Raw-row class:</strong> {@link Row}, {@code Object} or another supertype of {@code Row}: the driver's row
     *     itself, whatever its column count</li>
     * <li><strong>Single-value type:</strong> any other type ({@code String}, {@code Long}, {@code long[]}, ...): the value of a
     *     one-column row, converted to that type</li>
     * </ul>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is found, the mapped value is returned as a <i>present</i>
     * {@code Optional}. Because {@code Optional} cannot carry a {@code null} payload, the mapped value
     * itself must be non-null. For a single-value {@code targetClass}, a {@code NULL} column maps to the default
     * value of that type: the primitive default for a primitive class token (for example, {@code int.class} yields
     * {@code Optional.of(0)}), an empty value for a type whose default is not {@code null} such as {@code Optional},
     * {@code Nullable} or {@code OptionalInt} (for example, {@code Optional.class} yields {@code Optional.of(Optional.empty())}),
     * and {@code null} for a wrapper or other reference type, which causes the {@link NullPointerException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<User> user = executor.findFirst(User.class,
     *     "SELECT * FROM users WHERE email = ? LIMIT 1", email); // present Optional with the first matching User
     *
     * // No rows matched -> Optional.empty()
     * Optional<User> none = executor.findFirst(User.class,
     *     "SELECT * FROM users WHERE email = ?", unknownEmail); // returns Optional.empty() when no row matches
     *
     * Optional<Map> userData = executor.findFirst(Map.class,
     *     "SELECT name, email FROM users WHERE id = ?", userId); // present Optional holding a Map of the row
     *
     * Optional<Object[]> row = executor.findFirst(Object[].class,
     *     "SELECT count(*), max(created_at) FROM events"); // present Optional holding an Object[] of the columns
     * }</pre>
     *
     * @param <T> the type to map the result row to
     * @param targetClass an entity class with getter/setter methods, {@code Map.class}, a collection, an object
     *        array class, a raw-row class ({@code Row}, {@code Object}, ...), or a single-value type (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Optional<T>} holding the first mapped row when at least one row is
     *         returned; {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} or {@code query} is {@code null}, the CQL contains malformed or mixed parameter
     *         markers, the supplied parameter count or names do not match the prepared statement, a parameter value is rejected when
     *         converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the range of a CQL
     *         {@code date} (see <i>Number and Blob Conversion</i> in the class documentation), {@code targetClass} is a
     *         single-value type but the first row does not have exactly one column, or a map or collection {@code targetClass} rejects a
     *         column value (a {@code NULL} column in a {@code ConcurrentHashMap} or an {@code ArrayBlockingQueue}, or values a
     *         {@code TreeSet} cannot compare, for example)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws NullPointerException if the first row maps to a null value, which {@link Optional#of(Object)} cannot contain
     * @see #findFirst(String, Object...)
     * @see #findFirst(Class, Condition)
     */
    @Override
    public <T> Optional<T> findFirst(final Class<T> targetClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        final ResultSet resultSet = execute(query, parameters);
        final Row row = resultSet.one();

        // Mapped outside the positional-SP scope (see queryForSingleValue).
        return row == null ? (Optional<T>) Optional.empty() : Optional.of(withoutPositionalSpParameters(() -> readRow(targetClass, row)));
    }

    /**
     * Executes a CQL query and returns a Stream with a custom row mapper.
     *
     * <p>This method provides fine-grained control over row processing by allowing
     * you to specify a custom mapping function. The mapper receives both the column
     * definitions and each row, enabling sophisticated row processing logic.</p>
     *
     * <p>The returned Stream is lazy and processes rows on-demand, making it memory-efficient
     * for large result sets. However, ensure the Stream is properly closed to release resources.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Custom mapping with column inspection
     * BiFunction<ColumnDefinitions, Row, UserSummary> mapper = (columns, row) -> {
     *     UserSummary summary = new UserSummary();
     *
     *     for (int i = 0; i < columns.size(); i++) {
     *         String columnName = columns.get(i).getName().asInternal();
     *         Object value = row.getObject(i);
     *
     *         // Custom logic based on column names and values
     *         switch (columnName) {
     *             case "full_name" -> summary.setDisplayName((String) value);
     *             case "created_at" -> summary.setAge(calculateAge((Instant) value));
     *             case "status" -> summary.setActive("active".equals(value));
     *         }
     *     }
     *     return summary;
     * };
     *
     * try (Stream<UserSummary> summaries = executor.stream(
     *         "SELECT full_name, created_at, status FROM users WHERE department = ?",
     *         mapper, "engineering")) {
     *
     *     List<UserSummary> activeSummaries = summaries
     *         .filter(UserSummary::isActive)
     *         .toList();
     * }
     *
     * // A null rowMapper is rejected eagerly
     * executor.stream("SELECT * FROM users", (BiFunction<ColumnDefinitions, Row, User>) null); // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the type of objects in the returned stream
     * @param query the CQL query string
     * @param rowMapper a function that maps column definitions and rows to result objects
     * @param parameters the query parameters
     * @return a Stream of mapped objects
     * @throws IllegalArgumentException if {@code query} or {@code rowMapper} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the
     *         range of a CQL {@code date} (see <i>Number and Blob Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     * @see #stream(Class, String, Object...)
     */
    public <T> Stream<T> stream(final String query, final BiFunction<ColumnDefinitions, Row, T> rowMapper, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(query, cs.query);
        N.checkArgNotNull(rowMapper, cs.rowMapper);

        return Stream.of(execute(query, parameters).iterator()).map(createRowMapper(rowMapper));
    }

    /**
     * Executes a pre-configured CQL Statement and returns a Stream with a custom row mapper.
     *
     * <p>This method is similar to {@link #stream(String, BiFunction, Object...)} but accepts
     * a pre-configured Statement object instead of a query string. This is useful when you need
     * fine-grained control over statement configuration (consistency levels, timeouts, etc.)
     * or when working with complex prepared statements.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create a custom statement with specific settings
     * PreparedStatement preparedStatement = session.prepare(
     *     "SELECT id, name, last_login FROM users WHERE status = ?");
     *
     * BoundStatement statement = preparedStatement.bind("active")
     *     .setConsistencyLevel(ConsistencyLevel.LOCAL_QUORUM)
     *     .setTimeout(Duration.ofSeconds(30));
     *
     * // Custom mapper for user activity analysis
     * BiFunction<ColumnDefinitions, Row, UserActivity> mapper = (columns, row) -> {
     *     UUID id = row.getUuid("id");
     *     String name = row.getString("name");
     *     Instant lastLogin = row.getInstant("last_login");
     *
     *     return new UserActivity(id, name,
     *         lastLogin != null ? Duration.between(lastLogin, Instant.now()) : null);
     * };
     *
     * try (Stream<UserActivity> activities = executor.stream(statement, mapper)) {
     *     activities.filter(activity -> activity.getDaysSinceLogin() > 30)
     *              .forEach(System.out::println);
     * }
     *
     * // A null rowMapper is rejected eagerly
     * executor.stream(statement, (BiFunction<ColumnDefinitions, Row, UserActivity>) null); // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the type of objects in the returned stream
     * @param statement the configured CQL Statement to execute
     * @param rowMapper a function that maps column definitions and rows to result objects
     * @return a Stream of mapped objects
     * @throws IllegalArgumentException if {@code statement} or {@code rowMapper} is {@code null}
     * @throws RuntimeException if the session is closed or the driver rejects request submission or statement execution
     */
    public <T> Stream<T> stream(final Statement<?> statement, final BiFunction<ColumnDefinitions, Row, T> rowMapper)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(statement, cs.statement);
        N.checkArgNotNull(rowMapper, cs.rowMapper);

        return Stream.of(execute(statement).iterator()).map(createRowMapper(rowMapper));
    }

    /**
     * Executes a CQL statement without parameters and returns the raw ResultSet.
     *
     * <p>This method executes the provided CQL statement and returns the raw Cassandra
     * ResultSet. This is useful for DDL operations, simple queries without parameters,
     * or when you need direct access to the ResultSet for custom processing.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create table
     * executor.execute("CREATE TABLE IF NOT EXISTS users (id UUID PRIMARY KEY, name TEXT)");
     *
     * // Simple query
     * ResultSet results = executor.execute("SELECT * FROM users LIMIT 10");
     *
     * // Process results manually
     * for (Row row : results) {
     *     UUID id = row.getUuid("id");
     *     String name = row.getString("name");
     *     // Process row...
     * }
     * }</pre>
     *
     * @param query the CQL statement to execute
     * @return the raw ResultSet from Cassandra
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, or the supplied parameter count or names do not match the prepared statement
     * @throws AllNodesFailedException if every node tried by the driver fails to execute the request
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    @Override
    public ResultSet execute(final String query) throws IllegalArgumentException, AllNodesFailedException, RuntimeException {
        return session.execute(prepareStatement(query));
    }

    /**
     * Executes a parameterized CQL statement and returns the raw ResultSet.
     *
     * <p>This method supports multiple parameter binding styles and automatically prepares
     * and caches statements for optimal performance. The parameters can be provided in
     * various formats to match different use cases.</p>
     *
     * <p>Supported parameter formats:</p>
     * <ul>
     * <li><strong>Individual values:</strong> {@code execute("SELECT * FROM users WHERE id = ?", userId)}</li>
     * <li><strong>Array:</strong> {@code execute(query, new Object[] {val1, val2})}</li>
     * <li><strong>Collection:</strong> {@code execute(query, Arrays.asList(val1, val2))}</li>
     * <li><strong>Map:</strong> {@code execute("SELECT * FROM users WHERE name = :name", N.asMap("name", "John"))}</li>
     * <li><strong>Entity:</strong> {@code execute(query, userEntity)} (uses bean properties)</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Positional parameters
     * ResultSet users = executor.execute(
     *     "SELECT * FROM users WHERE status = ? AND created_at > ?",
     *     "active", yesterday);
     *
     * // Named parameters with map
     * Map<String, Object> params = new HashMap<>();
     * params.put("email", "john@example.com");
     * params.put("status", "active");
     * ResultSet result = executor.execute(
     *     "SELECT * FROM users WHERE email = :email AND status = :status", params);
     *
     * // Entity parameters
     * User searchCriteria = new User();
     * searchCriteria.setStatus("active");
     * searchCriteria.setDepartment("engineering");
     * ResultSet engineeringUsers = executor.execute(
     *     "SELECT * FROM users WHERE status = :status AND department = :department",
     *     searchCriteria);
     * }</pre>
     *
     * @param query the parameterized CQL statement
     * @param parameters the parameter values (can be individual values, arrays, collections, maps, or entities)
     * @return the raw ResultSet from Cassandra
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the
     *         range of a CQL {@code date} (see <i>Number and Blob Conversion</i> in the class documentation)
     * @throws AllNodesFailedException if every node tried by the driver fails to execute the request
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    @Override
    public ResultSet execute(final String query, final Object... parameters) throws IllegalArgumentException, AllNodesFailedException, RuntimeException {
        return session.execute(prepareStatement(query, parameters));
    }

    /**
     * Executes a CQL statement with named parameters provided as a Map.
     *
     * <p>This method allows you to execute parameterized CQL statements using named
     * parameters. The parameter names in the query should match the keys in the
     * provided Map. This approach is more readable and less error-prone than positional
     * parameters, especially for queries with many parameters.</p>
     *
     * <p>Supports both Cassandra native named parameters ({@code :paramName}) and
     * custom parameter placeholders. The method handles parameter binding automatically
     * and performs necessary type conversions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Query with named parameters
     * String query = "SELECT * FROM users WHERE department = :dept AND status = :status AND created_at > :since";
     *
     * Map<String, Object> params = new HashMap<>();
     * params.put("dept", "engineering");
     * params.put("status", "active");
     * params.put("since", Instant.now().minus(Duration.ofDays(30)));
     *
     * ResultSet results = executor.execute(query, params);
     *
     * // Alternative using N.asMap utility
     * ResultSet results2 = executor.execute(
     *     "SELECT * FROM orders WHERE user_id = :userId AND status = :status",
     *     N.asMap("userId", UUID.fromString("123e4567-e89b-12d3-a456-426614174000"),
     *             "status", "pending"));
     * }</pre>
     *
     * @param query the parameterized CQL statement
     * @param parameters the query parameters
     * @return the raw ResultSet from Cassandra
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type, or is a date (bare, wrapped, or in a list, set or map of dates) outside the
     *         range of a CQL {@code date} (see <i>Number and Blob Conversion</i> in the class documentation)
     * @throws AllNodesFailedException if every node tried by the driver fails to execute the request
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    @Override
    public ResultSet execute(final String query, final Map<String, Object> parameters)
            throws IllegalArgumentException, AllNodesFailedException, RuntimeException {
        return session.execute(prepareStatement(query, parameters));
    }

    /**
     * Executes a pre-configured CQL Statement and returns the raw ResultSet.
     *
     * <p>This method executes any type of Cassandra Statement object, including
     * BoundStatement, BatchStatement, or SimpleStatement. This provides maximum
     * flexibility when you need fine-grained control over statement configuration
     * such as consistency levels, timeouts, or the execution profile. (In driver 4.x the retry
     * policy is configured per execution profile, not on the statement.)</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Execute a prepared statement with custom settings
     * PreparedStatement preparedStatement = session.prepare(
     *     "INSERT INTO users (id, name, email) VALUES (?, ?, ?)");
     *
     * BoundStatement boundStatement = preparedStatement
     *     .bind(UUID.randomUUID(), "John Doe", "john@example.com")
     *     .setConsistencyLevel(ConsistencyLevel.QUORUM)
     *     .setTimeout(Duration.ofSeconds(10));
     *
     * ResultSet result = executor.execute(boundStatement);
     *
     * // Execute a batch statement
     * BatchStatement batch = BatchStatement.newInstance(BatchType.LOGGED)
     *     .add(statement1)
     *     .add(statement2)
     *     .add(statement3);
     *
     * ResultSet batchResult = executor.execute(batch);
     *
     * // Execute a simple statement with custom settings
     * SimpleStatement simpleStatement = SimpleStatement.builder(
     *         "SELECT * FROM users WHERE token(id) > token(?)")
     *     .addPositionalValue(lastId)
     *     .setPageSize(1000)
     *     .build();
     *
     * ResultSet pagedResults = executor.execute(simpleStatement);
     * }</pre>
     *
     * @param statement the configured CQL Statement to execute
     * @return the raw ResultSet from Cassandra
     * @throws IllegalArgumentException if {@code statement} is {@code null}
     * @throws AllNodesFailedException if every node tried by the driver fails to execute the request
     * @throws RuntimeException if the session is closed or the driver rejects request submission or statement execution
     */
    @Override
    public ResultSet execute(final Statement<?> statement) throws IllegalArgumentException, AllNodesFailedException, RuntimeException {
        N.checkArgNotNull(statement, cs.statement);

        return session.execute(statement);
    }

    /**
     * Closes this executor and releases all associated resources.
     *
     * <p>This method closes the underlying Cassandra session and releases all cached
     * prepared statements. Bound statements are created fresh and are not cached. After calling this method, the executor
     * should not be used for further database operations.</p>
     *
     * <p>This method is idempotent - calling it multiple times has the same effect as
     * calling it once. It's recommended to call {@link #close()} from a finally block
     * to ensure proper resource cleanup.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CassandraExecutor executor = new CassandraExecutor(session);
     * try {
     *     // Perform database operations
     * } finally {
     *     executor.close();
     * }
     * }</pre>
     *
     * @throws RuntimeException if the driver rejects closing the session (for example, when called on a driver I/O
     *         thread) or closing it fails; the prepared-statement cache is released in either case
     */
    public void close() throws RuntimeException {
        // WHY: a try/finally let a prepared-statement pool close failure replace a session close failure, which was lost.
        // Both resources are still closed after an earlier failure; the first failure is thrown, a later one suppressed into it.
        Throwable failure = null;

        try {
            if (!session.isClosed()) {
                session.close();
            }
        } catch (final RuntimeException | Error e) {
            failure = e;
        }

        try {
            preparedStatementPool.close();
        } catch (final RuntimeException | Error e) {
            if (failure == null) {
                failure = e;
            } else if (failure != e) {
                failure.addSuppressed(e);
            }
        }

        if (failure instanceof final Error error) {
            throw error;
        } else if (failure != null) {
            throw (RuntimeException) failure;
        }
    }

    // All five batch INSERT/UPDATE methods below accumulate statements in a builder: BatchStatement.add
    // copies all prior entries on each call, while the builder accumulates them in linear time.
    // Apply configStatement after build(); initializing a builder from a configured template copies settings
    // through driver getters, and getTimeout is broken in driver 4.19 (through 4.19.4).

    /**
     * Builds a {@link BatchStatement} containing one {@code INSERT} per entity.
     *
     * <p>Each element of {@code entities} is converted to a parameterized INSERT via
     * {@code prepareInsert(entity)} and added to a new batch of the given {@code type}.
     * The batch is not executed by this method.</p>
     *
     * @param entities the entities to insert; must be non-null, non-empty, and contain no {@code null}
     * @param type the batch type ({@link BatchType#LOGGED}, {@code UNLOGGED}, or {@code COUNTER});
     *        {@code null} is treated as {@code LOGGED}
     * @return a populated {@link BatchStatement} in input iteration order, with this executor's {@link StatementSettings}
     *         (the driver ignores the timeout of a batch; see the class documentation)
     * @throws IllegalArgumentException if {@code entities} is null, empty, or contains a {@code null} element, or an
     *         entity is not a supported bean or exposes no insertable properties, or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, a day outside the range of a
     *         CQL {@code date}, text for a {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchInsertStatement(final Collection<?> entities, final BatchType type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgument(N.notEmpty(entities), "'entities' can't be null or empty.");
        N.checkElementNotNull(entities);

        final List<SP> statements = new ArrayList<>(entities.size());

        for (final Object entity : entities) {
            statements.add(prepareInsert(entity));
        }

        return buildPositionalSpBatch(statements, type);
    }

    /**
     * Builds a {@link BatchStatement} containing one {@code INSERT} per property map.
     *
     * <p>Each element of {@code propsList} (a property-name &rarr; value map) is converted
     * to a parameterized INSERT for {@code targetClass} via {@code prepareInsert(targetClass, props)}
     * and added to a new batch of the given {@code type}.</p>
     *
     * @param targetClass the entity class whose table/columns are targeted
     * @param propsList property-name &rarr; value maps, one per INSERT;
     *        must be non-null, non-empty, and contain no {@code null} elements
     * @param type the batch type; {@code null} is treated as {@link BatchType#LOGGED}
     * @return a populated {@link BatchStatement} in input iteration order, with this executor's {@link StatementSettings}
     *         (the driver ignores the timeout of a batch; see the class documentation)
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propsList} is null, empty, or
     *         contains a {@code null} element, or a map in {@code propsList} is empty, or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, a day outside the range of a
     *         CQL {@code date}, text for a {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchInsertStatement(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList,
            final BatchType type) throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(N.notEmpty(propsList), "'propsList' can't be null or empty.");
        N.checkElementNotNull(propsList);

        final List<SP> statements = new ArrayList<>(propsList.size());

        for (final Map<String, Object> props : propsList) {
            statements.add(prepareInsert(targetClass, props));
        }

        return buildPositionalSpBatch(statements, type);
    }

    /**
     * Builds a {@link BatchStatement} containing one {@code UPDATE} per entity, restricted
     * to the columns named by {@code propNamesToUpdate}.
     *
     * <p>For each entity, an UPDATE is prepared via {@code prepareUpdate(entity, propNamesToUpdate)}
     * and added to a new batch of the given {@code type}. The WHERE clause is derived from
     * the entity's primary-key properties.</p>
     *
     * @param entities the entities to update; must be non-null, non-empty, and contain no {@code null}
     * @param propNamesToUpdate the property names to include in each UPDATE; must be non-null and non-empty
     * @param type the batch type; {@code null} is treated as {@link BatchType#LOGGED}
     * @return a populated {@link BatchStatement} in input iteration order, with this executor's {@link StatementSettings}
     *         (the driver ignores the timeout of a batch; see the class documentation)
     * @throws IllegalArgumentException if {@code entities} is null or empty or contains a {@code null} element,
     *         if {@code propNamesToUpdate} is null or empty, if an entity's class is not a bean class, if
     *         {@code propNamesToUpdate} contains a key property, if an entity has no declared key or a null/empty
     *         key value, or if a name in {@code propNamesToUpdate} is not a property of an entity's class, or a value is rejected when
     *         it is bound (see {@link #prepareStatement(String, Object...)}: a conversion that would change a number, a day outside
     *         the range of a CQL {@code date}, text for a {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchUpdateStatement(final Collection<?> entities, final Collection<String> propNamesToUpdate, final BatchType type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgument(N.notEmpty(entities), "'entities' can't be null or empty.");
        N.checkElementNotNull(entities);
        N.checkArgument(N.notEmpty(propNamesToUpdate), "'propNamesToUpdate' can't be null or empty");

        final List<SP> statements = new ArrayList<>(entities.size());

        for (final Object entity : entities) {
            statements.add(prepareUpdate(entity, propNamesToUpdate));
        }

        return buildPositionalSpBatch(statements, type);
    }

    /**
     * Builds a {@link BatchStatement} containing one {@code UPDATE} per property map.
     *
     * <p>For each map in {@code propsList}, the entry of each primary-key property of {@code targetClass} (a key registered or
     * annotated for it, see {@code getKeyNameSet(targetClass)}) is removed to form an equality WHERE clause, and the remaining
     * entries become the SET assignments (see {@link #prepareBatchMapUpdate(Class, Map)}). A key's entry is the one named exactly
     * as the key; without one, an entry whose name is the key property's canonical name or that the entity's {@code BeanInfo}
     * resolves to the key property (for example an entry {@code "url"} for the key property {@code URL} of {@code getURL()}), the
     * first in the map's iteration order. Each resulting UPDATE is added to a new batch of the given {@code type}. Every map must
     * therefore contain values for all primary-key columns of {@code targetClass}.</p>
     *
     * @param targetClass the entity class whose table/columns are targeted
     * @param propsList property-name &rarr; value maps, one per UPDATE; each map must include
     *        all primary-key values for {@code targetClass}. Must be non-null, non-empty,
     *        and contain no {@code null} elements
     * @param type the batch type; {@code null} is treated as {@link BatchType#LOGGED}
     * @return a populated {@link BatchStatement} in input iteration order, with this executor's {@link StatementSettings}
     *         (the driver ignores the timeout of a batch; see the class documentation)
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; {@code propsList} is null, empty, or
     *         contains a {@code null} element; {@code targetClass} declares no key; or a map lacks a key value, has a
     *         null/empty key value, or has no non-key property; or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, a day outside the range of a
     *         CQL {@code date}, text for a {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchUpdateStatement(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList,
            final BatchType type) throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgNotNull(targetClass, cs.targetClass);
        N.checkArgument(N.notEmpty(propsList), "'propsList' can't be null or empty.");
        N.checkElementNotNull(propsList);

        final List<SP> statements = new ArrayList<>(propsList.size());

        for (final Map<String, Object> props : propsList) {
            statements.add(prepareBatchMapUpdate(targetClass, props));
        }

        return buildPositionalSpBatch(statements, type);
    }

    // WHY: the batch builders bound each generated SP through prepareStatement(String, Object...) outside
    // withPositionalSpParameters, so a statement with a single marker whose value is a Map, Collection, array or bean (an entity
    // with one list or map column to write) had that value unpacked as the parameter container instead of bound to its column;
    // and every statement was parsed and its prepared statement looked up again. SP parameters already correspond 1-to-1 to the
    // generated markers: they are bound positionally (bindPositionalSpStatement), and the parsed CQL, PreparedStatement and
    // variable definitions are reused across consecutive statements of the same template.
    private BatchStatement buildPositionalSpBatch(final List<SP> statements, final BatchType type) {
        final BatchStatementBuilder stmt = BatchStatement.builder(type == null ? BatchType.LOGGED : type);
        String lastQuery = null;
        PreparedStatement lastPreStmt = null;
        ColumnDefinitions lastColDefs = null;

        for (final SP cp : statements) {
            final String query = cp.query();

            // Reuse the parsed CQL, PreparedStatement, and ColumnDefinitions across consecutive identical generated templates.
            if (!query.equals(lastQuery)) {
                final ParsedCql parseCql = parseCql(query);
                lastPreStmt = getOrPrepareStatement(parseCql.parameterizedCql());
                lastColDefs = lastPreStmt.getVariableDefinitions();
                lastQuery = query;
            }

            stmt.addStatement(bindPositionalSpStatement(lastPreStmt, lastColDefs, query, cp.parameters().toArray()));
        }

        return configStatement(stmt.build());
    }

    // Binds the positional values of one generated SP (values: a fresh array from cp.parameters().toArray(), converted in place),
    // with bindStatement's count checks and per-value conversion (toParameterValue) but none of its single-argument Map,
    // Collection, array or bean unpacking, which does not apply to SP parameters (see buildPositionalSpBatch).
    private BoundStatement bindPositionalSpStatement(final PreparedStatement preStmt, final ColumnDefinitions columnDefinitions, final String query,
            final Object[] values) {
        final int parameterCount = columnDefinitions.size();

        if (parameterCount == 0) {
            if (values.length == 0) {
                return bind(preStmt);
            }

            throw new IllegalArgumentException("Too many parameters for parameterless query: expected 0 but got " + values.length + " for query: " + query);
        }

        if (values.length != parameterCount) {
            throw new IllegalArgumentException((values.length < parameterCount ? "Not enough" : "Too many") + " parameters for parameterized query: expected "
                    + parameterCount + " but got " + values.length + " for query: " + query);
        }

        for (int i = 0; i < parameterCount; i++) {
            final DataType colType = columnDefinitions.get(i).getType();
            final Class<?> javaClass = protocolCodeDataType.get(colType.getProtocolCode());

            if (values[i] == null) {
                // Keep explicit nulls as null.
                continue;
            }

            values[i] = toStructBindValue(colType, values[i], columnDefinitions, null, i);

            if (javaClass == null || javaClass.isAssignableFrom(values[i].getClass()) || acceptsBindValue(colType, values[i])) {
                // Accepted directly without conversion.
            } else {
                values[i] = toParameterValue(values[i], javaClass, colType, columnDefinitions, null, i);
            }
        }

        return bind(preStmt, values);
    }

    /**
     * Builds a {@link BatchStatement} that runs the same CQL {@code query} once per element
     * of {@code parametersList}, each with its own parameter binding.
     *
     * <p>Each element of {@code parametersList} is forwarded as the {@code parameters} argument
     * to {@link #prepareStatement(String, Object...)}, so it may itself be an {@code Object[]},
     * a {@link Collection}, a {@link Map} (for named parameters), or a bean.</p>
     *
     * @param query the CQL statement to execute; must be non-null
     * @param parametersList parameter bundles, one per execution; must be non-null, non-empty,
     *        and contain no {@code null} elements
     * @param type the batch type; {@code null} is treated as {@link BatchType#LOGGED}
     * @return a populated {@link BatchStatement} in input iteration order, with this executor's {@link StatementSettings}
     *         (the driver ignores the timeout of a batch; see the class documentation)
     * @throws IllegalArgumentException if {@code query} is {@code null}; {@code parametersList} is null, empty, or
     *         contains a {@code null} element; the CQL contains malformed or mixed parameter markers; an element's
     *         values do not match the prepared statement's parameter count or names; or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, a day outside the range of a
     *         CQL {@code date}, text for a {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected Statement<?> prepareBatchUpdateStatement(final String query, final Collection<?> parametersList, final BatchType type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgNotNull(query, cs.query);
        N.checkArgument(N.notEmpty(parametersList), "'parametersList' can't be null or empty.");
        N.checkElementNotNull(parametersList);

        final ParsedCql parseCql = parseCql(query);
        final PreparedStatement preStmt = getOrPrepareStatement(parseCql.parameterizedCql());
        final ColumnDefinitions columnDefinitions = preStmt.getVariableDefinitions();
        final BatchStatementBuilder stmt = BatchStatement.builder(type == null ? BatchType.LOGGED : type);

        for (final Object params : parametersList) {
            stmt.addStatement(bindStatement(query, parseCql, preStmt, columnDefinitions, params));
        }

        return configStatement(stmt.build());
    }

    /**
     * Creates a new, empty {@link BatchStatement} of the given type and applies this
     * executor's {@link StatementSettings} via {@link #configStatement(Statement)}.
     *
     * <p>The batch helpers above do not use this method: they accumulate statements with
     * {@link BatchStatement#builder(BatchType)} and configure the built batch. It is kept to fulfill the
     * {@code CassandraExecutorBase} contract.</p>
     *
     * @param type the batch type ({@link BatchType#LOGGED}, {@code UNLOGGED}, or {@code COUNTER});
     *        {@code null} is treated as {@code LOGGED}
     * @return a configured, empty {@link BatchStatement}
     */
    @Override
    protected BatchStatement prepareBatchStatement(final BatchType type) {
        final BatchStatement stmt = BatchStatement.newInstance(type == null ? BatchType.LOGGED : type);

        return configStatement(stmt);
    }

    /**
     * Creates a fresh bound statement for a parameterless query. Only the immutable prepared form is cached,
     * keyed by the resolved CQL text rather than a possible {@link CqlMapper} identifier.
     *
     * @param query the CQL text or mapper identifier
     * @return a newly bound, configured statement
     * @throws IllegalArgumentException if {@code query} is {@code null}, an unmapped query contains malformed or mixed
     *         parameter markers, or the resolved query contains bind markers
     * @throws RuntimeException if the driver fails to prepare the resolved CQL or the session is closed
     */
    @Override
    protected BoundStatement prepareStatement(final String query) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(query, cs.query);

        final ParsedCql parseCql = parseCql(query);
        final String cql = parseCql.parameterizedCql();
        final int parameterCount = parseCql.parameterCount();

        if (parameterCount > 0) {
            throw new IllegalArgumentException("No parameters supplied for parameterized query: expected " + parameterCount + " for query: " + query);
        }

        return bind(getOrPrepareStatement(cql));
    }

    /**
     * Resolves, prepares, and binds a parameterized query. Prepared statements are cached by resolved CQL text;
     * positional arrays and collections must contain exactly one value per driver bind marker.
     *
     * <p>A codec registered for a scalar or bean value takes precedence over expanding bean properties or
     * coercing it to the column's default Java type. Positional collections and named maps retain their
     * usual parameter-container behavior; in particular, a Map keyed by the name of a query's single named
     * marker is always read as the named-parameter container, even when that marker's column is itself a map
     * type. For a query with a single positional {@code ?} marker, a single parameter is read as follows: a Map that contains
     * the marker's column name as a key is the named-parameter container (its value under that name is bound) unless the column's
     * codec, or for a {@code map} column a codec registered for its type and the Map, accepts the whole Map as the column value;
     * a Map without that name (or without the name of a single named marker) is bound whole when its class or a registered codec
     * makes it the column value, and, for a UDT column, is written as that UDT when it has an entry named after one of the
     * UDT's fields (a Map naming neither the marker nor a field is a named-parameter container missing its parameter); a
     * collection the column's codec accepts is the column value, and otherwise
     * a single-element collection, a {@code Set} as well as a {@code List}, is unwrapped to its element when the column's codec (or
     * Java type) accepts that element, also for a {@code list}, {@code set} or {@code map} column (so {@code List.of(List.of(1, 2))}
     * binds {@code [1, 2]} to a {@code list<int>} column). A bean's properties are matched to parameter names by property name (naming-policy variants
     * included) or by the column name declared with {@code @Column}, and read through their getters or, for a property backed
     * only by a public field, that field. A name that names a field-only property, such as {@code isActive}, or is its
     * {@code @Column} name reads that field even when a getter-backed property answers it only through a get/set/is/has-prefixed
     * spelling (or, for a name naming the field-only property exactly, such as {@code ID} beside {@code getId()} or {@code url}
     * beside {@code getURL()}, only by ignoring case), while a getter-backed property is not matched
     * through an {@code @JsonXmlField} name or alias, so such a name is a missing parameter. A single value of a type
     * that abacus handles as a value although it has getters and setters (e.g. a {@code Calendar} or {@code ByteBuffer}) is one positional value,
     * not a bean. A single empty map, collection, or array supplies no values, so it is accepted for a query without
     * bind markers.</p>
     *
     * <p>A value (a collection, map or array among the unpacked values included) that neither the column's codec nor a codec
     * registered for the column type and the value accepts is converted to the column's Java type. An array, or a collection
     * of another kind (a {@code Set} for a {@code list} column), bound to a {@code list} or {@code set} column is given, like any
     * other value, to the codec the registry selects for the column type and the value (such as
     * {@code ExtraTypeCodecs.INT_LIST_TO_ARRAY} for an {@code int[]}, whichever other codecs are registered for the same CQL
     * type), and is converted into the column's collection only when no registered codec accepts it. A value already of the column's Java
     * class ({@code List}, {@code Set} or {@code Map} for a collection column) is bound unchanged, its elements included, so one
     * whose elements do not fit the column ({@code List.of(1L, 2L)} for a {@code list<int>} column) fails in the driver with a
     * {@link CodecNotFoundException}, except a UDT's field map: a {@code Map} for a UDT column, and each {@code Map} among the
     * elements, keys and values for the UDTs of a {@code list}, {@code set} or {@code map} column, that no codec accepts and
     * that has an entry named after at least one of the UDT's fields is written as that UDT, each field from the entry named
     * exactly after it (case-sensitively, by the field's internal name) and {@code null} without one, its other entries being
     * ignored (the form a UDT column read into a {@code Map<String, Object>} property has, so such an entity is written back;
     * a {@code Map} for a nested UDT field of such a {@code Map} takes the same rule). A {@code Map} naming no field of the UDT,
     * an empty one included, is not converted: for the column (or an element, key or value of its collection) it is bound
     * unchanged and the driver rejects it, and for a nested UDT field, at any depth, the bind fails with a
     * {@code CodecNotFoundException} naming the parameter and the field (a UDT of {@code null} fields is written from a
     * {@code Map} with a field mapped to {@code null}). A value of the wrong type for its field fails with a
     * {@code CodecNotFoundException}, and a value a field rejects (text that is not base64 for a {@code blob} field, a day outside
     * the range of a CQL {@code date}) with an {@code IllegalArgumentException}, each naming the parameter and the field by its path
     * from the column's UDT ({@code inn.street}). The field maps for a {@code list} column (or field) are written as a list of as
     * many UDTs, also when given in a {@code Set}; for a {@code set} the UDTs they write are a set (two maps writing equal UDTs are
     * one element), and two {@code map} keys writing equal UDTs are rejected with an {@code IllegalArgumentException} naming the
     * parameter, as one entry would be lost. A collection or map of another
     * kind than its column (a {@code List} for a tuple, UDT or
     * {@code map} column) fails with a {@code CodecNotFoundException} too. A value the conversion rejects
     * (text that is not a date for a {@code date} or {@code timestamp} column, for example) is bound unchanged, and the driver then
     * fails with a {@link CodecNotFoundException}; empty text binds {@code NULL} to a {@code date}, {@code time} or
     * {@code timestamp} column. A conversion that would change a number is
     * rejected (see <i>Number and Blob Conversion</i> in the class documentation): a number with a fractional part (such as a
     * {@code Double}, {@code Float}, {@code BigDecimal} or {@code Fraction}) for an integer column, a finite number beyond the
     * range of a {@code float} or {@code double} column, and a number for a {@code timestamp}, {@code date} or {@code time} column
     * (epoch milliseconds) that is not a whole number within the {@code long} range; so is a value converted to a day outside the
     * range of a CQL {@code date} for a {@code date} column, and a {@code java.time.LocalDate} outside it bound as is (also as an
     * element, key or value of a {@code list}, {@code set} or {@code map} of dates). A {@code String}, {@code StringBuilder} or
     * {@code StringBuffer} for a {@code blob} column is decoded as base64, and any other
     * value of a JDK or abacus class for it except a {@code byte[]} is bound unchanged; an empty {@code Optional}-like value for it is
     * bound as {@code null}. A present {@code Optional}-like value for any column is bound as its content would be, so a codec
     * registered for the content's class applies and a wrapped number is checked like a bare one.</p>
     *
     * @param query the CQL text or mapper identifier
     * @param parameters positional values, a single positional array/collection, or a named map/bean
     * @return a newly bound, configured statement
     * @throws IllegalArgumentException if {@code query} is {@code null}, an unmapped query contains malformed or mixed
     *         parameter markers, named values cannot be resolved, the positional value count does not match, a value's
     *         conversion to its column's type would change the number, a value converted for a {@code date} column, or a
     *         {@code java.time.LocalDate} bound as is (bare, in an {@code Optional}-like wrapper, or in a list, set or map of dates),
     *         is a day outside the range of a CQL {@code date}, text for a {@code blob} column is not valid base64, a UDT field
     *         rejects its value, or two keys of a {@code map} are written as the same UDT
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare the resolved CQL or the session is closed, a bean property
     *         getter fails, or the driver rejects a bound value (a {@link CodecNotFoundException}, also for a collection or map
     *         of another kind than its column, such as a {@code List} for a tuple or UDT column)
     */
    @Override
    protected BoundStatement prepareStatement(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(query, cs.query);

        if (N.isEmpty(parameters)) {
            return prepareStatement(query);
        }

        final ParsedCql parseCql = parseCql(query);
        final PreparedStatement preStmt = getOrPrepareStatement(parseCql.parameterizedCql());

        return bindStatement(query, parseCql, preStmt, preStmt.getVariableDefinitions(), parameters);
    }

    private BoundStatement bindStatement(final String query, final ParsedCql parseCql, final PreparedStatement preStmt,
            final ColumnDefinitions columnDefinitions, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        final int parameterCount = columnDefinitions.size();
        final boolean positionalSp = isPositionalSpParameters();
        DataType colType = null;
        Class<?> javaClass = null;

        if (parameterCount == 0) {
            // A single empty Map/Collection/array supplies zero parameters (e.g. execute(query, emptyMap)): it must not be
            // counted as one value, except when SP.parameters() explicitly supplied one positional value.
            if (!positionalSp && parameters.length == 1 && (parameters[0] instanceof final Map<?, ?> m && m.isEmpty()
                    || parameters[0] instanceof final Collection<?> c && c.isEmpty() || parameters[0] instanceof final Object[] a && a.length == 0)) {
                return bind(preStmt);
            }

            throw new IllegalArgumentException("Too many parameters for parameterless query: expected 0 but got " + parameters.length + " for query: " + query);
        } else if (N.isEmpty(parameters)) {
            throw new IllegalArgumentException("Null or empty parameters for parameterized query: " + query);
        }

        final Map<Integer, String> namedParameters = parseCql.namedParameters();

        if (positionalSp) {
            // SP.parameters() already holds positional column values: never treat a single Collection, Map, array, or bean
            // parameter as a multi-parameter container.
            if (parameterCount == 1 && parameters.length == 1) {
                colType = columnDefinitions.get(0).getType();
                javaClass = protocolCodeDataType.get(colType.getProtocolCode());

                if (parameters[0] != null) {
                    // A UDT's field map (also among the elements of a collection for a column holding UDTs): see toStructBindValue.
                    final Object structValue = toStructBindValue(colType, parameters[0], columnDefinitions, namedParameters, 0);

                    if (structValue != parameters[0]) {
                        // WHY: not bound at once: the converted value still takes the conversion every positional SP value
                        // takes (a Set of field maps for a list column becomes the list, as among two or more SP parameters).
                        return bindPositionalSpStatement(preStmt, columnDefinitions, query, new Object[] { structValue });
                    }
                }

                if (parameters[0] == null || javaClass == null || javaClass.isAssignableFrom(parameters[0].getClass())
                        || acceptsBindValue(colType, parameters[0])) {
                    return bind(preStmt, parameters);
                }
            }
        } else if (parameterCount == 1 && parameters.length == 1) {
            if (parameters[0] == null) {
                return bind(preStmt, parameters);
            }

            // A Map keyed by the name of the query's single marker (":name"/"#{name}", or a positional "?" marker's column name
            // when the column codec does not accept the outer Map directly as the column value) is the named-parameter container,
            // not the column value itself.
            if (parameters[0] instanceof final Map<?, ?> m) {
                if (N.notEmpty(namedParameters)) {
                    if (!containsKeySafely(m, namedParameters.get(0))) {
                        colType = columnDefinitions.get(0).getType();
                        javaClass = protocolCodeDataType.get(colType.getProtocolCode());

                        // A Map without the marker's name is no named-parameter container: bound whole if the column's codec or
                        // a codec registered for it accepts it (WHY: as for a positional marker below).
                        if (javaClass == null || javaClass.isAssignableFrom(m.getClass()) || acceptsBindValue(colType, m)) {
                            // The column value; Map keys and values for the UDTs of a map column are written as those UDTs.
                            return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                        } else if (isUdtFieldMap(colType, m)) {
                            // A UDT's field map for the marker's UDT column (see the positional marker below).
                            return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                        }
                    }
                } else {
                    colType = columnDefinitions.get(0).getType();
                    javaClass = protocolCodeDataType.get(colType.getProtocolCode());
                    final TypeCodec<Object> defaultCodec = codecRegistry == null ? null : codecRegistry.codecFor(colType);

                    // WHY: only the column's default codec was asked, so with a codec registered for the whole Map of a map
                    // column (a map<text, timestamp> column "ts" and ExtraTypeCodecs.TIMESTAMP_MILLIS_SYSTEM) Map.of("ts", 1000L)
                    // was read as the named-parameter container and 1000L was bound, although a registered codec accepting the
                    // value takes precedence (and earlier versions bound the whole Map to a map column). For a column of another
                    // type a Map keyed by its name stays the named-parameter container even when a codec registered for that type
                    // accepts any Map (a MappingCodec<String, Map> for text): named maps keep their container behavior.
                    if ((defaultCodec != null && codecAccepts(defaultCodec, m)) || (javaClass == Map.class && acceptsScalarCodec(colType, m))) {
                        return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                    }

                    final ColumnDefinition col0 = columnDefinitions.get(0);
                    final CqlIdentifier id0 = col0 == null ? null : col0.getName();
                    final String col0Name = id0 == null ? null : id0.asInternal();
                    final boolean isMapParamContainer = col0Name != null && containsKeySafely(m, col0Name)
                            && (defaultCodec != null || javaClass != Map.class || m.get(col0Name) instanceof Map);

                    // A Map that is no named-parameter container is the column value if its class or a registered codec says
                    // so (WHY: a Map without the column's name for a text column with a registered Map codec failed with
                    // "Missing required parameter").
                    if (!isMapParamContainer && (javaClass == null || javaClass.isAssignableFrom(m.getClass()) || acceptsBindValue(colType, m))) {
                        // The column value; Map keys and values for the UDTs of a map column are written as those UDTs.
                        return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                    } else if (!isMapParamContainer && isUdtFieldMap(colType, m)) {
                        // WHY: a UDT column read into a Map property is the UDT's field map, but the Map given back for the column's
                        // single marker was taken for a named-parameter container and failed with "Missing required parameter". A
                        // Map that is not keyed by the column's name and has an entry named after a field of the column's UDT is that
                        // UDT's field map: it is written as the UDT, as among two or more parameters (see toStructBindValue). A Map
                        // naming no field is no UDT value anywhere; here it stays a named-parameter container (and so fails as
                        // before, with "Missing required parameter").
                        return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                    }
                }
            } else {
                colType = columnDefinitions.get(0).getType();
                javaClass = protocolCodeDataType.get(colType.getProtocolCode());

                // A list, set or map column's Java type (List, Set, Map) does not decide here: it says nothing about the elements,
                // and a single Collection is either the column value or a one-value positional container, which the column's codec
                // decides below (List.of(List.of(1, 2)) for a list<int> column is the container of [1, 2], List.of(1, 2) the value).
                if (javaClass != null && javaClass != List.class && javaClass != Set.class && javaClass != Map.class
                        && javaClass.isAssignableFrom(parameters[0].getClass())) {
                    return bind(preStmt, parameters);
                } else if (parameters[0] instanceof final Collection<?> c) {
                    final TypeCodec<Object> defaultCodec = codecRegistry == null ? null : codecRegistry.codecFor(colType);

                    if (defaultCodec != null && codecAccepts(defaultCodec, c)) {
                        return bind(preStmt, toStructBindValue(colType, c, columnDefinitions, namedParameters, 0));
                    } else if (c.size() == 1) {
                        final Object tmp = c.iterator().next();

                        // Likewise the one element is the column value by its class only for a scalar column; for a list, set or
                        // map column the codec decides (a List<Long> element is no list<int> value), as for the whole Collection.
                        if (tmp == null
                                || (javaClass != null && javaClass != List.class && javaClass != Set.class && javaClass != Map.class
                                        && javaClass.isAssignableFrom(tmp.getClass()))
                                || (defaultCodec != null ? (codecAccepts(defaultCodec, tmp) || acceptsScalarCodec(colType, tmp))
                                        : (javaClass == null || javaClass.isAssignableFrom(tmp.getClass())))) {
                            return bind(preStmt, tmp);
                        }
                    }

                    if (javaClass == null || javaClass.isAssignableFrom(c.getClass())) {
                        // The column value; its Map elements for a column holding UDTs are written as those UDTs.
                        return bind(preStmt, toStructBindValue(colType, c, columnDefinitions, namedParameters, 0));
                    }
                } else if (javaClass == null || acceptsParameter(colType, parameters[0])) {
                    return bind(preStmt, parameters);
                }
            }
        }

        Object[] values = parameters;

        if (!positionalSp && parameters.length == 1 && parameters[0] != null && (parameters[0] instanceof Map || isBeanParameter(parameters[0]))) {
            values = new Object[parameterCount];
            final Object parameter_0 = parameters[0];
            final boolean isCassandraNamedParameters = N.isEmpty(namedParameters);
            String parameterName = null;
            if (parameter_0 instanceof Map) {
                @SuppressWarnings("unchecked")
                final Map<String, Object> m = (Map<String, Object>) parameter_0;

                for (int i = 0; i < parameterCount; i++) {
                    parameterName = isCassandraNamedParameters ? columnDefinitions.get(i).getName().asInternal() : namedParameters.get(i);

                    if (parameterName == null) {
                        throw new IllegalArgumentException("Parameter name at index " + i + " is null");
                    }

                    // WHY: the safe lookups: a Map that cannot hold String keys (a TreeMap of Integer keys, given for the single
                    // marker of a UDT column, whose field map it is not) failed with a bare ClassCastException from its own lookup;
                    // it holds no parameter of that name.
                    values[i] = getSafely(m, parameterName);

                    if ((values[i] == null) && !containsKeySafely(m, parameterName)) {
                        throw new IllegalArgumentException("Missing required parameter: '" + parameterName + "'");
                    }
                }
            } else {
                //noinspection UnnecessaryLocalVariable
                final Object entity = parameter_0;
                final Class<?> clazz = entity.getClass();
                Map<String, String> columnToPropNameMap = null;
                BeanInfo beanInfo = null;
                Method propGetMethod = null;
                String propName = null;

                for (int i = 0; i < parameterCount; i++) {
                    parameterName = isCassandraNamedParameters ? columnDefinitions.get(i).getName().asInternal() : namedParameters.get(i);

                    if (parameterName == null) {
                        throw new IllegalArgumentException("Parameter name at index " + i + " is null");
                    }

                    propGetMethod = Beans.getPropGetter(clazz, parameterName);
                    propName = null;

                    if (fieldOnlyPropInfoShadowedByGetterAlias(clazz, parameterName, propGetMethod) != null) {
                        // WHY: the getter lookup also accepts a get/set/is/has-prefixed spelling, so the marker ":isActive" bound the
                        // getter-backed property active (getActive()) instead of the field-only property isActive. Read the field-only
                        // property the bean's BeanInfo resolves the name to (the branch below).
                        propGetMethod = null;
                    } else if (propGetMethod == null) {
                        if (columnToPropNameMap == null) {
                            columnToPropNameMap = QueryUtil.columnToPropNameMap(clazz);
                        }

                        propName = columnToPropNameMap.get(parameterName);
                        propGetMethod = propName == null ? null : Beans.getPropGetter(clazz, propName);

                        if (fieldOnlyPropInfoShadowedByGetterAlias(clazz, propName, propGetMethod) != null) {
                            // WHY: the same lookup on the @Column route took a field-only property over too: ":active_flag" (or a "?"
                            // of the column active_flag) of @Column("active_flag") public String isActive bound getActive(). Resolve
                            // the name in the branch below, in toEntity's order (a property named after it first, then the field-only
                            // property its @Column name maps to).
                            propGetMethod = null;
                        }
                    }

                    if (propGetMethod != null) {
                        values[i] = ClassUtil.invokeMethod(entity, propGetMethod);
                    } else {
                        // WHY: a property backed only by a public field has no getter, so a bean of such properties (which abacus,
                        // insert/update and toEntity read through its BeanInfo) failed with "Missing required parameter". Resolve
                        // the name as toEntity resolves a column: the bean's own property names, then the @Column names.
                        // WHY: only to a property WITHOUT a getter of its own (withoutOwnGetter): PropInfo.getPropValue reads the field,
                        // so a getter-backed property
                        // reached through a BeanInfo alias (an @JsonXmlField alias) bound the raw field and bypassed its getter; such a
                        // name stays unresolved, as before the fallback existed.
                        if (beanInfo == null) {
                            beanInfo = ParserUtil.getBeanInfo(clazz);
                        }

                        PropInfo propInfo = withoutOwnGetter(clazz, beanInfo.getPropInfo(parameterName));

                        if (propInfo == null && propName != null) {
                            propInfo = withoutOwnGetter(clazz, beanInfo.getPropInfo(propName));
                        }

                        if (propInfo == null) {
                            throw new IllegalArgumentException("Missing required parameter: '" + parameterName + "'");
                        }

                        values[i] = propInfo.getPropValue(entity);
                    }
                }
            }
        } else if (!positionalSp && (parameters.length == 1) && (parameters[0] != null)) {
            if (parameters[0] instanceof Object[]) {
                values = (Object[]) parameters[0];
            } else if (parameters[0] instanceof final Collection<?> c) {
                values = c.toArray(new Object[0]);
            }
        }

        if (values.length != parameterCount) {
            throw new IllegalArgumentException((values.length < parameterCount ? "Not enough" : "Too many") + " parameters for parameterized query: expected "
                    + parameterCount + " but got " + values.length + " for query: " + query);
        }

        // Defensive copy: 'values' may alias the caller's own array (the varargs array itself, or an
        // Object[] passed as the single parameter); the conversion loop below must not mutate caller data.
        // WHY: an Object[] copy, not clone(): the caller's array may be a typed one (an Integer[] or String[] passed as the
        // varargs array or as the single parameter), and storing a converted value (a Long for a bigint column, an Instant for a
        // timestamp one, a List for a list column) into a clone of it failed with ArrayStoreException.
        if (values == parameters || (!positionalSp && parameters.length == 1 && parameters[0] == values)) {
            values = java.util.Arrays.copyOf(values, values.length, Object[].class);
        }

        for (int i = 0; i < parameterCount; i++) {
            colType = columnDefinitions.get(i).getType();
            javaClass = protocolCodeDataType.get(colType.getProtocolCode());

            if (values[i] == null) {
                // Keep explicit nulls as null. The driver will bind or reject them according to the column type.
                continue;
            }

            // A UDT's field map (also among the elements of a collection for a column holding UDTs) is written as that UDT.
            values[i] = toStructBindValue(colType, values[i], columnDefinitions, namedParameters, i);

            if (javaClass == null || javaClass.isAssignableFrom(values[i].getClass()) || acceptsBindValue(colType, values[i])) {
                // continue;
            } else {
                // A value the conversion rejects is kept (the driver reports it); a lossy number conversion or invalid base64 text
                // for a blob column throws IllegalArgumentException naming the parameter.
                values[i] = toParameterValue(values[i], javaClass, colType, columnDefinitions, namedParameters, i);
            }
        }

        return bind(preStmt, values);
    }

    /**
     * Converts a non-null bind value that neither the column's codec nor a registered codec accepts (see
     * {@link #acceptsBindValue(DataType, Object)}), as {@link #prepareStatement(String, Object...)} binds it. A present value wrapper
     * (see {@link #wrappedValue(Object)}; a nested one included) binds as its content would: content of the column's Java type, or
     * content the column's codec or a registered codec accepts, is bound as is, content that is or holds a UDT's field map for a
     * column holding a UDT is bound as that UDT (see {@link #toStructBindValue}) and then offered and converted like any other
     * content, and other content is converted by
     * {@link #toBindValue}; content that conversion keeps unchanged (it has no form for the column) leaves the wrapper itself
     * unchanged, so the driver reports it. An empty wrapper is {@code null} for a {@code blob} (or custom-type) column and is
     * converted as a whole for any other column ({@code N.convert} gives {@code null} for a scalar column). Any other value is
     * converted by {@link #toBindValue}.
     *
     * @throws IllegalArgumentException if the value or the wrapper's content cannot be bound without changing it (see
     *         {@link #toBindValue})
     * @throws ArithmeticException if the value or the wrapper's content is out of the range of its column (see {@link #toBindValue})
     * @throws RuntimeException if a codec lookup or the conversion fails otherwise
     */
    private Object toParameterValue(final Object value, final Class<?> javaClass, final DataType colType, final ColumnDefinitions variables,
            final Map<Integer, String> namedParameters, final int index) throws IllegalArgumentException, ArithmeticException, RuntimeException {
        final Object content = wrappedValue(value);

        if (content == null) {
            // WHY: the blob rule binds a JDK or abacus value unchanged, which made an EMPTY Optional-like value
            // (Optional.empty(), Nullable.of(null), Holder.of(null), OptionalInt.empty(), ...) fail with CodecNotFoundException,
            // where N.convert had bound NULL, as it still does for an int or text column (an entity insert with an empty
            // Optional<ByteBuffer> or Nullable<byte[]> property, which reads back as empty).
            if (javaClass == ByteBuffer.class) {
                return null;
            }
        } else if (content != NOT_A_WRAPPER) {
            // WHY: codec acceptance was checked only on the wrapper, and its content was converted by abacus rules
            // alone (N.convert for most columns, the blob rules for a blob column). So an Optional<Payload> was rejected for a blob or
            // custom-type column (CodecNotFoundException) even though a registered TypeCodec<Payload> accepts the Payload bound bare,
            // and for any other column it was silently stored in abacus's form (JSON or toString() text for a text column) instead
            // of the codec's; a wrapped number also skipped the lossy-number check (Optional.of(1.5) was bound to an int column as
            // 1). Offer the content to the codecs first and convert it by the same rules as a bare value.
            // WHY: the content's UDT field maps are written as UDTs first, and the result is then offered and converted like any other
            // content, so a Set of field maps in a wrapper for a list column still becomes the list (it was returned as the Set).
            final Object structContent = toStructBindValue(colType, content, variables, namedParameters, index);

            if (javaClass.isAssignableFrom(structContent.getClass()) || acceptsBindValue(colType, structContent)) {
                return structContent;
            }

            final Object bound = toParameterValue(structContent, javaClass, colType, variables, namedParameters, index);

            return bound == content ? value : bound;
        }

        final Object bound = toBindValue(value, javaClass, colType, variables, namedParameters, index);

        // WHY: an array, or a collection of another kind, of UDT field maps (an Object[] or a Set of Maps for a list<frozen<udt>>
        // column) becomes the column's collection only here, so its Maps are written as UDTs now. Only an array or a collection:
        // a Map for a list or set column is no collection of field maps (N.convert makes it the one element of a list, which was
        // then silently written as a list of one UDT); it stays bound as that list, which the driver rejects.
        return bound == value || !(value instanceof Collection || value instanceof Object[]) ? bound
                : toStructBindValue(colType, bound, variables, namedParameters, index);
    }

    /**
     * Returns the non-null bind value {@code value} of a column of CQL type {@code colType} in the form the driver encodes when it
     * is, or holds, a UDT's field map (the form a UDT column read into a {@code Map} property has, see
     * {@link #toStructValue(Type, Object)}): a {@code Map} for a UDT column that neither the column's codec nor a registered
     * codec accepts (see {@link #acceptsBindValue(DataType, Object)}), and a {@code Collection} or {@code Map} for a
     * {@code list}, {@code set} or {@code map} column holding a UDT that has a {@code Map} where the column has a UDT, is
     * converted by {@link #toDriverStructValue(Object, DataType, boolean, boolean)} with its column rule: a {@code Map} is written as the
     * UDT only if it is the UDT's field map, that is, has an entry named exactly (case-sensitively, by the field's internal
     * name) after at least one of the UDT's fields; its other entries are ignored, and a field without an entry is
     * {@code null}. Any other value is returned unchanged, including a {@code Map} that names no field of the UDT (an empty one
     * too) and a {@code List} for a UDT column, which the driver then rejects. A {@code Map} for a nested UDT field (at any depth)
     * must name a field of its UDT too. Before that, a {@code Collection} or {@code Map} for a {@code list}, {@code set} or
     * {@code map} column holding a {@code vector} that no codec accepts has the collections and arrays at its vector positions
     * bound as {@code CqlVector}s (see {@link #toDriverVectorValue}).
     *
     * @throws CodecNotFoundException if the value of a UDT field has no codec, or a {@code Map} for a nested UDT field names no
     *         field of it; the message names the parameter and the field (by its path, {@code inn.street})
     * @throws IllegalArgumentException if a UDT field rejects its value (text that is not base64 for a {@code blob} field, a day
     *         outside the range of a CQL {@code date} for a {@code date} field), or two keys of a {@code map} are written as the
     *         same UDT or vector (which would lose an entry); the message names the parameter and, for a field, its path
     * @throws RuntimeException if a codec lookup fails, a field value cannot be set otherwise, or a registered codec fails to
     *         encode a {@code Map}
     */
    private Object toStructBindValue(final DataType colType, final Object value, final ColumnDefinitions variables, final Map<Integer, String> namedParameters,
            final int index) throws RuntimeException {
        if ((value instanceof Map || value instanceof Collection) && !(colType instanceof com.datastax.oss.driver.api.core.type.VectorType)
                && containsVector(colType) && (!acceptsBindValue(colType, value) || holdsNonDriverVector(value, colType))) {
            // WHY: a list of lists (or of arrays) given for a list<frozen<vector<float, 3>>> column, the form such a column is read
            // into (List<List<Float>>), was bound as it is and rejected by the driver (CodecNotFoundException), as a List<Float> for
            // a vector column was; its vectors are bound as CqlVectors here, as a vector column's value is (toBindValue).
            // WHY not the codec's acceptance alone: the driver's list, set and map codecs look at their first element only, so a
            // CqlVector followed by a List<Float> was accepted, left as it was, and failed to encode (IllegalArgumentException).
            final Object withVectors;

            try {
                withVectors = toDriverVectorValue(value, colType, variables, namedParameters, index);
            } catch (final UdtFieldValueException e) {
                throw e.withPrefix("Cannot bind " + valueClassName(value) + " value to " + describeParameter(variables, namedParameters, index)
                        + " of CQL type " + colType.asCql(false, true) + ": ");
            }

            return toUdtBindValue(colType, withVectors, variables, namedParameters, index);
        }

        return toUdtBindValue(colType, value, variables, namedParameters, index);
    }

    // The UDT part of toStructBindValue (see there).
    private Object toUdtBindValue(final DataType colType, final Object value, final ColumnDefinitions variables, final Map<Integer, String> namedParameters,
            final int index) throws RuntimeException {
        // WHY: a UDT column read into a Map<String, Object> property is the UDT's field map (and a list<frozen<udt>> column
        // read into a List<Map<String, Object>> a list of them), and a UDT FIELD given such a Map is written field by field, but a
        // column was not: no codec accepts the Map, it has no conversion to a UdtValue, and it was bound unchanged, so the driver
        // failed with a bare ClassCastException from its codec inference (a List of Maps is of a list column's own Java class and
        // was not even offered a conversion). An entity read that way could not be written back. A codec registered for the
        // column type and the value still comes first (here, and per Map element in toDriverStructValue).
        if (!(value instanceof Map || value instanceof Collection) || !containsUdt(colType)) {
            return value;
        }

        if (colType instanceof UserDefinedType) {
            if (!(value instanceof Map) || acceptsBindValue(colType, value)) {
                return value;
            }
        } else {
            final int kinds = udtValueKinds(value, colType);

            // Nothing to write as a UDT: driver values, values of a registered codec (beans), or no element at all.
            if ((kinds & UDT_AS_MAP) == 0) {
                return value;
            }

            // WHY: only the lookup the driver's own bind makes (by the value) decides here, not the column's default codec: with a
            // codec registered for the UDT and a Map, the default codec of a list<frozen<udt>> column accepts a List of Maps, but the
            // driver cannot select it for that value (its inference casts the UDT type to a map type and fails), so the value bound
            // as it is always failed; each such Map is encoded by the registered codec instead (toDriverStructValue). And the
            // registry infers a collection's codec from its FIRST element, so a list of a driver UdtValue followed by a field map
            // was accepted and then failed when encoded: a value holding both is converted without asking.
            if ((kinds & UDT_AS_OTHER) == 0 && acceptsScalarCodec(colType, value)) {
                return value;
            }
        }

        try {
            return toDriverStructValue(value, colType, true, true);
        } catch (final UdtFieldCodecNotFoundException e) {
            // WHY: the driver's exception for a value of the wrong type for its field ("[INT <-> java.lang.Long]") named neither the
            // parameter nor the field. Same exception type, CQL type and Java type, with the original as the cause.
            throw e.withPrefix("Cannot bind " + valueClassName(value) + " value to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                    + colType.asCql(false, true) + ": ");
        } catch (final UdtFieldValueException e) {
            // WHY: a value a UDT field rejects (base64 text, a day out of the date range) and two map keys written as the same UDT
            // named neither the parameter nor (below the column UDT's own fields) the field's path.
            throw e.withPrefix("Cannot bind " + valueClassName(value) + " value to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                    + colType.asCql(false, true) + ": ");
        } catch (final UdtFieldArithmeticException e) {
            // An element of a vector field out of the range of its integer type: named the same way.
            throw e.withPrefix("Cannot bind " + valueClassName(value) + " value to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                    + colType.asCql(false, true) + ": ");
        }
    }

    private static final int UDT_AS_MAP = 1;
    private static final int UDT_AS_OTHER = 2;

    // What value, a bind value of the list, set or map type cqlType, holds where the type has a UDT (at any collection depth):
    // UDT_AS_MAP for a Map, UDT_AS_OTHER for any other non-null value (a driver UdtValue, a bean of a registered codec), or both.
    private static int udtValueKinds(final Object value, final DataType cqlType) {
        if (value == null || cqlType == null) {
            return 0;
        } else if (cqlType instanceof UserDefinedType) {
            return value instanceof Map ? UDT_AS_MAP : UDT_AS_OTHER;
        } else if (!containsUdt(cqlType)) {
            return 0;
        }

        int kinds = 0;

        if (value instanceof final Collection<?> collection) {
            final DataType elementType = cqlType instanceof final com.datastax.oss.driver.api.core.type.ListType listType ? listType.getElementType()
                    : cqlType instanceof final com.datastax.oss.driver.api.core.type.SetType setType ? setType.getElementType() : null;

            for (final Object element : collection) {
                if ((kinds |= udtValueKinds(element, elementType)) == (UDT_AS_MAP | UDT_AS_OTHER)) {
                    break;
                }
            }
        } else if (value instanceof final Map<?, ?> map && cqlType instanceof final com.datastax.oss.driver.api.core.type.MapType mapType) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                kinds |= udtValueKinds(entry.getKey(), mapType.getKeyType()) | udtValueKinds(entry.getValue(), mapType.getValueType());

                if (kinds == (UDT_AS_MAP | UDT_AS_OTHER)) {
                    break;
                }
            }
        }

        return kinds;
    }

    // Whether map is a field map of the UDT type colType: a Map with an entry named exactly (case-sensitively, by the internal
    // field name) after at least one of the UDT's fields. Only such a Map is written as the UDT where a column takes one (a UDT
    // column, or a UDT of a collection column): see toStructBindValue. An empty Map, a Map of other keys (a field name in another
    // case, a typo) and a Map that cannot hold String keys are none.
    private static boolean isUdtFieldMap(final DataType colType, final Map<?, ?> map) {
        if (colType instanceof final UserDefinedType userType && !map.isEmpty()) {
            for (final CqlIdentifier fieldName : userType.getFieldNames()) {
                if (containsKeySafely(map, fieldName.asInternal())) {
                    return true;
                }
            }
        }

        return false;
    }

    // map.get(name), with a map that cannot hold String keys (a TreeMap of Integer keys, whose lookup compares the name with its
    // keys and throws ClassCastException) read as having no such entry (see containsKeySafely).
    private static Object getSafely(final Map<?, ?> map, final String name) {
        try {
            return map.get(name);
        } catch (final ClassCastException | NullPointerException e) {
            return null;
        }
    }

    // The CodecNotFoundException for a value that cannot be written as a UDT value: a field value of a type no codec writes for
    // the field (the driver's exception, its cause), or a Map that names none of the fields of the UDT it is given for (see
    // noFieldMap). It carries the CQL and Java type of its cause, and a message that names the field by its path from the UDT
    // being written ("inn.street" for the field street of the nested UDT field inn) and, once toStructBindValue has caught it, the
    // parameter.
    private static final class UdtFieldCodecNotFoundException extends CodecNotFoundException {
        private static final long serialVersionUID = 1L;

        private final String fieldPath; // null: the value of a UDT itself, not yet a field's
        private final String detail;
        private final String message;

        private UdtFieldCodecNotFoundException(final String fieldPath, final String detail, final String message, final CodecNotFoundException cause) {
            super(cause, cause.getCqlType(), cause.getJavaType());
            this.fieldPath = fieldPath;
            this.detail = detail;
            this.message = message;
        }

        // e, thrown for the value of the field fieldName of the UDT whose CQL text is udtCql, as that field's exception.
        static UdtFieldCodecNotFoundException ofField(final String fieldName, final String udtCql, final CodecNotFoundException e) {
            if (e instanceof final UdtFieldCodecNotFoundException inner) {
                final String path = inner.fieldPath == null ? fieldName : fieldName + "." + inner.fieldPath;

                return new UdtFieldCodecNotFoundException(path, inner.detail, "the value of UDT field '" + path + "' of " + udtCql + " " + inner.detail,
                        (CodecNotFoundException) inner.getCause());
            }

            final String detail = "has no codec (" + e.getMessage() + ")";

            return new UdtFieldCodecNotFoundException(fieldName, detail, "the value of UDT field '" + fieldName + "' of " + udtCql + " " + detail, e);
        }

        // The exception for map, given as a value of the UDT udt (whose CQL text is udtCql), which names none of its fields.
        static UdtFieldCodecNotFoundException noFieldMap(final DataType udt, final String udtCql, final Map<?, ?> map) {
            final String detail = "is a Map that names no field of " + udtCql
                    + " (field names are matched exactly; a UDT of null fields is written from a Map with a field mapped to null)";

            return new UdtFieldCodecNotFoundException(null, detail, "the value " + detail, new CodecNotFoundException(udt, GenericType.of(map.getClass())));
        }

        // This exception with prefix (the bind parameter it was thrown for) before its message.
        UdtFieldCodecNotFoundException withPrefix(final String prefix) {
            return new UdtFieldCodecNotFoundException(fieldPath, detail, prefix + message, (CodecNotFoundException) getCause());
        }

        @Override
        public String getMessage() {
            return message;
        }
    }

    // The IllegalArgumentException for a value a UDT field rejects (text that is not base64 for a blob field, a day outside the
    // range of a CQL date for a date field) or for two map keys written as the same key: thrown with the rejection's own message
    // (which names the field and its index in its UDT), then, passed up through each enclosing UDT field (setUdtFieldNamed), named
    // by the field's path from the UDT being written ("w.d"), and, once toStructBindValue has caught it, by the parameter.
    private static final class UdtFieldValueException extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;

        private final String fieldPath; // null: the rejection itself, not yet a field's
        private final String detail; // the rejection's own message
        private final String message;

        UdtFieldValueException(final String message, final Throwable cause) {
            this(null, message, message, cause);
        }

        private UdtFieldValueException(final String fieldPath, final String detail, final String message, final Throwable cause) {
            super(message, cause);
            this.fieldPath = fieldPath;
            this.detail = detail;
            this.message = message;
        }

        // e, thrown for the value of the field fieldName of the UDT whose CQL text is udtCql, as that field's exception.
        static UdtFieldValueException ofField(final String fieldName, final String udtCql, final UdtFieldValueException e) {
            final String path = e.fieldPath == null ? fieldName : fieldName + "." + e.fieldPath;

            return new UdtFieldValueException(path, e.detail, "the value of UDT field '" + path + "' of " + udtCql + " is rejected: " + e.detail, e.getCause());
        }

        // This exception with prefix (the bind parameter it was thrown for) before its message.
        UdtFieldValueException withPrefix(final String prefix) {
            return new UdtFieldValueException(fieldPath, detail, prefix + message, getCause());
        }

        @Override
        public String getMessage() {
            return message;
        }
    }

    // The ArithmeticException for an element of a vector field of a UDT out of the range of its integer element type, named as a
    // UdtFieldValueException is: by the field, then by its path from the UDT being written, then by the parameter.
    private static final class UdtFieldArithmeticException extends ArithmeticException {
        private static final long serialVersionUID = 1L;

        private final String fieldPath; // null: the rejection itself, not yet a field's
        private final String detail; // the rejection's own message
        private final String message;

        UdtFieldArithmeticException(final String message, final Throwable cause) {
            this(null, message, message, cause);
        }

        private UdtFieldArithmeticException(final String fieldPath, final String detail, final String message, final Throwable cause) {
            super(message);
            this.fieldPath = fieldPath;
            this.detail = detail;
            this.message = message;
            initCause(cause);
        }

        // This exception, thrown for the value of the field fieldName of the UDT whose CQL text is udtCql, as that field's.
        UdtFieldArithmeticException ofField(final String fieldName, final String udtCql) {
            final String path = fieldPath == null ? fieldName : fieldName + "." + fieldPath;

            return new UdtFieldArithmeticException(path, detail, "the value of UDT field '" + path + "' of " + udtCql + " is rejected: " + detail, getCause());
        }

        // This exception with prefix (the bind parameter it was thrown for) before its message.
        UdtFieldArithmeticException withPrefix(final String prefix) {
            return new UdtFieldArithmeticException(fieldPath, detail, prefix + message, getCause());
        }

        @Override
        public String getMessage() {
            return message;
        }
    }

    // Whether registry.codecFor(cqlType, value) certainly finds no codec that accepts value, decided without that lookup: value is
    // a Map for a UDT type, a non-empty collection whose first element is a non-empty Map for a list or set of a UDT, or a map
    // whose first key or value is a non-empty Map where its map type has a UDT (the field-map forms a UDT is read into: a Map
    // property, a UDTCodec<Map>), and no codec registered in registry accepts cqlType
    // and value. For such a value the registry's own codec inference always fails (it reads a Map at a UDT position as a CQL map,
    // a ClassCastException) or yields a codec that does not accept it, so its answer depends on the registered codecs alone, which
    // are asked here in its order. False when that cannot be decided (any other value, a registry of another class, registered
    // codecs that cannot be read, or one whose accepts check fails): the caller asks the registry, as before.
    // WHY: the lookup of such a value, a miss for every nested UDT given as a field map (the form a UDTCodec<Map> now decodes a
    // nested UDT in), built and caught an exception per value: encoding a decoded UDT with one nested UDT and one list of UDTs took
    // about 7.6 microseconds against 1.5 for the same value holding driver UdtValues. No result is cached (a codec may be
    // registered at any time, and a codec's accepts may look at the value), so no lookup depends on an earlier one.
    private static boolean hasNoCodec(final CodecRegistry registry, final DataType cqlType, final Object value) {
        if (cqlType instanceof UserDefinedType) {
            if (!(value instanceof Map)) {
                return false;
            }
        } else if (cqlType instanceof com.datastax.oss.driver.api.core.type.ListType || cqlType instanceof com.datastax.oss.driver.api.core.type.SetType) {
            if (!(((com.datastax.oss.driver.api.core.type.ContainerType) cqlType).getElementType() instanceof UserDefinedType)
                    || !(value instanceof final Collection<?> collection) || collection.isEmpty()
                    || !(collection.iterator().next() instanceof final Map<?, ?> first) || first.isEmpty()) {
                return false;
            }
        } else if (cqlType instanceof final com.datastax.oss.driver.api.core.type.MapType mapType) {
            // The registry infers a map's codec from its first entry: a non-empty Map as its key or value where the map type has
            // a UDT is read as a CQL map there (ClassCastException), whatever the other one is.
            if (!(value instanceof final Map<?, ?> map) || map.isEmpty()) {
                return false;
            }

            final Map.Entry<?, ?> first = map.entrySet().iterator().next();

            if (!(mapType.getKeyType() instanceof UserDefinedType && first.getKey() instanceof final Map<?, ?> key && !key.isEmpty())
                    && !(mapType.getValueType() instanceof UserDefinedType && first.getValue() instanceof final Map<?, ?> entryValue
                            && !entryValue.isEmpty())) {
                return false;
            }
        } else {
            return false;
        }

        final List<TypeCodec<?>> registered = RegisteredCodecs.of(registry);

        if (registered == null) {
            return false;
        }

        try {
            for (final TypeCodec<?> codec : registered) {
                if (codec.accepts(cqlType) && codec.accepts(value)) {
                    return false;
                }
            }
        } catch (final RuntimeException e) {
            return false; // the registry's own lookup meets (and reports) the same failure
        }

        return true;
    }

    // Read access to the codecs registered in the driver's DefaultCodecRegistry (its userCodecs list, which its lookups check in
    // order before inferring a codec), for hasNoCodec. The fields are resolved once; where they cannot be (another driver version,
    // a security manager), and for a registry of any other class, a subclass that overrides a part of the lookup (which may look
    // codecs up otherwise), or one built with other built-in (primitive) codecs than the driver's own (which the lookup checks
    // first, by the CQL type's protocol code), of(...) is null and every lookup is left to the registry. (CodecRegistry.DEFAULT,
    // the registry of a detached type, is a subclass that only refuses register.)
    private static final class RegisteredCodecs {
        private static final Class<?> DEFAULT_REGISTRY_CLASS = classOrNull("com.datastax.oss.driver.internal.core.type.codec.registry.DefaultCodecRegistry");
        private static final java.lang.reflect.Field USER_CODECS = cachingRegistryField("userCodecs", List.class);
        private static final java.lang.reflect.Field PRIMITIVE_CODECS = cachingRegistryField("primitiveCodecs", TypeCodec[].class);
        private static final Object[] DRIVER_PRIMITIVE_CODECS = driverPrimitiveCodecs();
        private static final Set<String> LOOKUP_METHOD_NAMES = Set.of("codecFor", "inspectType", "inferJavaTypeFromCqlType", "inferCqlTypeFromValue",
                "createCodec", "getCachedCodec", "matches");

        // Whether a registry class looks codecs up as DefaultCodecRegistry does: that class, or a subclass declaring none of the
        // methods of the lookup. Decided once per class.
        private static final ClassValue<Boolean> STOCK_LOOKUP = new ClassValue<>() {
            @Override
            protected Boolean computeValue(final Class<?> type) {
                if (DEFAULT_REGISTRY_CLASS == null || !DEFAULT_REGISTRY_CLASS.isAssignableFrom(type)) {
                    return Boolean.FALSE;
                }

                try {
                    for (Class<?> cls = type; cls != DEFAULT_REGISTRY_CLASS; cls = cls.getSuperclass()) {
                        for (final Method method : cls.getDeclaredMethods()) {
                            if (LOOKUP_METHOD_NAMES.contains(method.getName())) {
                                return Boolean.FALSE;
                            }
                        }
                    }
                } catch (final RuntimeException | LinkageError e) {
                    return Boolean.FALSE;
                }

                return Boolean.TRUE;
            }
        };

        private static Class<?> classOrNull(final String className) {
            try {
                return Class.forName(className, false, CodecRegistry.class.getClassLoader());
            } catch (final ClassNotFoundException | LinkageError | RuntimeException e) {
                return null;
            }
        }

        // The field name of CachingCodecRegistry, made accessible, or null when it is not there with a type assignable to type.
        private static java.lang.reflect.Field cachingRegistryField(final String name, final Class<?> type) {
            try {
                final Class<?> cachingRegistry = classOrNull("com.datastax.oss.driver.internal.core.type.codec.registry.CachingCodecRegistry");

                if (DEFAULT_REGISTRY_CLASS == null || cachingRegistry == null || !cachingRegistry.isAssignableFrom(DEFAULT_REGISTRY_CLASS)) {
                    return null;
                }

                final java.lang.reflect.Field field = cachingRegistry.getDeclaredField(name);

                if (!type.isAssignableFrom(field.getType())) {
                    return null;
                }

                field.setAccessible(true);

                return field;
            } catch (final NoSuchFieldException | RuntimeException e) {
                logger.debug("The codecs of the driver's codec registry are not readable; every codec lookup asks the registry", e);
                return null;
            }
        }

        // The driver's own built-in codecs (CodecRegistryConstants.PRIMITIVE_CODECS), with which a DefaultCodecRegistry is built by
        // default, or null when they cannot be read.
        private static Object[] driverPrimitiveCodecs() {
            try {
                final Class<?> constants = classOrNull("com.datastax.oss.driver.internal.core.type.codec.registry.CodecRegistryConstants");

                return constants == null ? null : (Object[]) constants.getField("PRIMITIVE_CODECS").get(null);
            } catch (final ReflectiveOperationException | RuntimeException e) {
                return null;
            }
        }

        // The registered codecs of registry, or null when they cannot be read or the registry looks codecs up otherwise (see
        // above). The live list: read, never changed.
        @SuppressWarnings("unchecked")
        static List<TypeCodec<?>> of(final CodecRegistry registry) {
            if (USER_CODECS == null || PRIMITIVE_CODECS == null || DRIVER_PRIMITIVE_CODECS == null || registry == null
                    || !STOCK_LOOKUP.get(registry.getClass())) {
                return null;
            }

            try {
                final Object[] primitiveCodecs = (Object[]) PRIMITIVE_CODECS.get(registry);

                // A registry built with other built-in codecs (new DefaultCodecRegistry(name, codecs...)) may have one for a UDT,
                // list or set type that its lookup checks before the registered ones.
                if (primitiveCodecs != DRIVER_PRIMITIVE_CODECS && !java.util.Arrays.equals(primitiveCodecs, DRIVER_PRIMITIVE_CODECS)) {
                    return null;
                }

                return (List<TypeCodec<?>>) USER_CODECS.get(registry);
            } catch (final IllegalAccessException | RuntimeException e) {
                return null;
            }
        }
    }

    /**
     * Returns whether a single parameter is a bean whose properties supply named values, rather than one positional value.
     */
    private static boolean isBeanParameter(final Object parameter) {
        final Class<?> cls = parameter.getClass();

        // Beans.isBeanClass is also true for value types that merely have getters and setters, e.g. GregorianCalendar
        // (Calendar.getInstance()) or ByteBuffer; abacus's Type for those is not a bean type, and they must be bound
        // (converted) as a value, like they are among two or more positional parameters.
        return Beans.isBeanClass(cls) && N.typeOf(cls).isBean();
    }

    /**
     * Returns whether {@code map} contains the String key {@code name}, treating a map that cannot hold String keys as
     * not containing it.
     */
    private static boolean containsKeySafely(final Map<?, ?> map, final String name) {
        try {
            return map.containsKey(name);
        } catch (final ClassCastException | NullPointerException e) {
            // Map.containsKey may throw for a key of an inappropriate type: a sorted map with non-String keys (for example
            // a TreeMap<Integer, String> bound as the value of a map<int, text> column) compares the String name against
            // its own keys. Such a map cannot be a name -> value container, so it is the column value itself.
            return false;
        }
    }

    /**
     * Returns whether the default codec, or a registered scalar/bean codec, accepts a non-null single parameter without conversion,
     * for the single-parameter disambiguation of {@code bindStatement}: a container (a {@code Collection}, {@code Map} or array) is
     * offered to the column's default codec only, as it may be a positional or named parameter bundle. A value already unpacked
     * as one column's value is checked by {@link #acceptsBindValue(DataType, Object)} instead.
     *
     * @throws RuntimeException if the default codec cannot be resolved, or codec lookup or an acceptance callback fails
     *         other than because no value-specific codec is registered
     */
    private boolean acceptsParameter(final DataType colType, final Object value) throws RuntimeException {
        final TypeCodec<Object> defaultCodec = codecRegistry == null ? null : codecRegistry.codecFor(colType);

        if (defaultCodec != null && codecAccepts(defaultCodec, value)) {
            return true;
        }

        // Containers can represent positional or named parameter bundles; do not infer a scalar codec for them.
        if (value instanceof Collection || value instanceof Map || value.getClass().isArray()) {
            return false;
        }

        return acceptsScalarCodec(colType, value);
    }

    /**
     * Returns whether a non-null value that is one column's value (an unpacked positional or named value, an SP parameter, or a
     * value wrapper's content) is bound without conversion: the column's default codec or a codec registered for the column type
     * and the value accepts it ({@code codecFor(colType, value)}, as the driver selects the codec when it binds the value), a
     * {@code Collection}, {@code Map} or array included, for a {@code list} or {@code set} column as for any other: only a value
     * no registered codec accepts is converted (an array, or a {@code Set} for a {@code list} column, into the column's
     * collection).
     *
     * @throws RuntimeException if the default codec cannot be resolved, or codec lookup or an acceptance callback fails
     *         other than because no value-specific codec is registered
     */
    private boolean acceptsBindValue(final DataType colType, final Object value) throws RuntimeException {
        // WHY: acceptsParameter never offers a container to a registered codec (it may be a parameter bundle there), so a
        // Map or List bound to a text column with a registered MappingCodec<String, Map> was converted to abacus's JSON text
        // instead, although a codec registered for the value takes precedence over that conversion (see prepareStatement).
        final TypeCodec<Object> defaultCodec = codecRegistry == null ? null : codecRegistry.codecFor(colType);

        if (defaultCodec != null && codecAccepts(defaultCodec, value)) {
            return true;
        }

        // WHY: the registry is asked for every value, a container (array, Collection, Map) included, on every bind. Failed
        // container lookups used to be remembered per value shape (its class and its first element's class) to save the
        // exception the registry builds for a miss, which made a bind depend on the binds before it: a codec whose
        // accepts(Object) looks at more than that shape (a text codec accepting a List only if every element is a String) was
        // skipped for ["a", "b"] after a miss for ["a", 1], and a codec registered after a miss was not used. A value is
        // accepted or converted the same way whatever was bound before.
        // WHY: no exception for a list or set column either. An array or a Collection of another kind bound to one (a String[] or
        // int[] property, a Set for a list column, a List for a set column) used to be offered only to the column's codec
        // (codecFor(colType): the first codec registered for that CQL type, or the driver's own) and converted when that codec
        // rejected it, to save the failed lookup. So with two codecs registered for list<int>, the int[] codec the driver itself
        // selects for an int[] was bypassed and abacus's ArrayList was bound instead. The registry gives no way to detect a miss
        // without the lookup (its registered codecs are not exposed, and it does not cache a miss), so the common miss pays for
        // it: measured per value, about 7 to 9 microseconds for an array bound to a list column or a List to a set column (the
        // registry builds a CodecNotFoundException), 0.2 for a Set bound to a list column (a ClassCastException in the registry's
        // inference), against under 0.1 for a value a codec accepts.
        return acceptsScalarCodec(colType, value);
    }

    // codec.accepts(value), with a collection or map value whose first element (key or value) is null not accepted: a collection
    // codec passes that element to its element codec's accepts(Object), which may reject a null with NullPointerException (the
    // driver 3 codecs all do). Such a value has no element to match a codec by.
    private static boolean codecAccepts(final TypeCodec<?> codec, final Object value) {
        try {
            return codec.accepts(value);
        } catch (final NullPointerException e) {
            if (value instanceof Collection || value instanceof Map) {
                return false;
            }

            throw e;
        }
    }

    private boolean acceptsScalarCodec(final DataType colType, final Object value) {
        if (codecRegistry == null) {
            return false;
        }

        try {
            if (hasNoCodec(codecRegistry, colType, value)) {
                // A UDT's field map (or a list or set of them) no codec is registered for: no lookup, which builds an exception.
                return false;
            }

            // WHY: the codec must accept the value itself. For an EMPTY collection or map the registry infers the Java type from
            // the column's CQL type and returns the column's own codec without checking the value's class, so an empty Set for a
            // list<text> column, an empty List for a set<text> one, or an empty Map for a set, list, UDT or tuple column was bound
            // raw and failed when encoded (ClassCastException) instead of being converted to the column's type.
            final TypeCodec<Object> codec = codecRegistry.codecFor(colType, value);

            return codec != null && codecAccepts(codec, value);
        } catch (final CodecNotFoundException e) {
            return false;
        } catch (final IllegalArgumentException | ClassCastException | NullPointerException e) {
            // WHY: for a collection or map value no registered codec accepts, the registry infers the codec from its first
            // element (key and value): it rejects a null one (IllegalArgumentException "Can't infer list codec because the first
            // element is null"), and casts the column type to the container type it expects (ClassCastException for a List bound
            // to a text column). Such a value has no codec of its own; it is converted (or reported by the driver) like any other.
            if (value instanceof Collection || value instanceof Map) {
                return false;
            }

            throw e;
        }
    }

    /**
     * Returns the cached prepared statement for {@code cql}, preparing (and caching) it on a miss. A closed cache is
     * treated as a miss: the statement is prepared without being cached. Any other {@link IllegalStateException} raised by
     * the cache propagates.
     *
     * @throws RuntimeException if the driver cannot prepare the CQL or the session is closed
     * @throws IllegalStateException if the statement cache fails for a reason other than being closed
     */
    private PreparedStatement getOrPrepareStatement(final String cql) throws RuntimeException {
        // The cache is only an optimization. The pool also closes itself from its own JVM shutdown hook, after which get/put
        // throw IllegalStateException; CQL executed by an application's shutdown hook must still run (uncached) then.
        // WHY: only a CLOSED cache is a miss. Swallowing every IllegalStateException hid any other cache failure (the driver 3
        // executor's getCachedStatement/cacheStatement rethrow unless the pool is closed); the two executors now agree.
        final boolean cacheable = cql.length() <= POOLABLE_LENGTH;
        PreparedStatement preStmt = null;

        if (cacheable && !preparedStatementPool.isClosed()) {
            try {
                final PoolableAdapter<PreparedStatement> wrapper = preparedStatementPool.get(cql);

                if (wrapper != null) {
                    preStmt = wrapper.value();
                }
            } catch (final IllegalStateException e) {
                if (!preparedStatementPool.isClosed()) {
                    throw e;
                }

                // Closed concurrently: a cache miss.
            }
        }

        if (preStmt == null) {
            preStmt = prepare(cql);

            if (cacheable && !preparedStatementPool.isClosed()) {
                try {
                    preparedStatementPool.put(cql, Poolable.wrap(preStmt));
                } catch (final IllegalStateException e) {
                    if (!preparedStatementPool.isClosed()) {
                        throw e;
                    }

                    // Closed concurrently: use the statement uncached.
                }
            }
        }

        return preStmt;
    }

    /**
     * @throws IllegalArgumentException if {@code query} is null
     * @throws RuntimeException if the session is closed or the driver cannot prepare {@code query}
     */
    @Override
    protected PreparedStatement prepare(final String query) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(query, cs.query);

        if (logger.isDebugEnabled()) {
            logger.debug("Preparing CQL: {}", query);
        }

        return session.prepare(query);
    }

    /**
     * Binds the values as they are (no conversion), after rejecting a {@link LocalDate} outside the range of a CQL {@code date}
     * ({@code -5877641-06-23} to {@code +5881580-07-11}) for a {@code date} column, or among the elements, keys or values of a
     * {@code Collection}, {@code Object[]} or {@code Map} for a {@code list}, {@code set} or {@code map} of dates, which the
     * driver's date codec would store as another day.
     *
     * @throws IllegalArgumentException if {@code preStmt} is null, or a {@code LocalDate} for a {@code date} is out of that range
     * @throws RuntimeException if a value cannot be encoded for its CQL type (a {@link CodecNotFoundException}, also for a
     *         {@code Collection} or {@code Map} of another kind than its column, where the driver's codec inference fails with a
     *         {@code ClassCastException}, kept as the cause) or configured statement settings are rejected
     */
    @Override
    protected BoundStatement bind(final PreparedStatement preStmt, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(preStmt, cs.preStmt);

        // WHY: every bind path ends here (positional, named, bean and Map parameters, SP and batch rows), with each value in the
        // form the driver encodes, so this is where a LocalDate bound without conversion is range-checked (see checkDateRange).
        if (parameters != null) {
            ColumnDefinitions variables = null;

            for (int i = 0; i < parameters.length; i++) {
                final Object parameter = parameters[i];

                if (mayHoldDate(parameter)) {
                    if (variables == null && (variables = preStmt.getVariableDefinitions()) == null) {
                        break;
                    }

                    if (i >= variables.size()) {
                        break;
                    }

                    final ColumnDefinition variable = variables.get(i);
                    final DataType colType = variable == null ? null : variable.getType();
                    final ColumnDefinitions vars = variables;
                    final int index = i;

                    checkDateRange(colType, parameter, colType, true, () -> describeParameter(vars, null, index));
                }
            }
        }

        final BoundStatement stmt;

        try {
            stmt = preStmt.bind(parameters);
        } catch (final ClassCastException e) {
            throw containerCodecNotFound(preStmt, parameters, e);
        }

        return configStatement(stmt);
    }

    // The exception to throw for a ClassCastException raised by the driver's bind: a CodecNotFoundException (with that exception as
    // its cause) naming the Collection or Map parameter whose codec LOOKUP failed with it, or whose inferred codec does not accept
    // it and failed to encode it, or e itself when it has another origin.
    // WHY: for a Collection or Map value no codec accepts, the driver infers a codec from the value's kind and casts the column
    // type to the container type it expects, so a List bound to a tuple, UDT or map column, or a Map to a UDT column that it is
    // no field map of or to an int column, failed with a bare ClassCastException that named neither the column type nor the
    // value, where the documented failure of a value the driver cannot encode is its CodecNotFoundException (which the driver 3
    // executor's driver throws for the same values, and a UDT field reports: see udtFieldCodec).
    // WHY: the driver's steps are repeated in its order (for each value: look its codec up, then encode it), and the walk ends at
    // the first value that fails either step, which is where the driver failed. Looking only for a Collection or Map whose lookup
    // fails blamed a later Map parameter for the ClassCastException that a registered codec's encode had thrown for an earlier
    // one; such an exception (a codec's own failure) is rethrown as it is.
    private RuntimeException containerCodecNotFound(final PreparedStatement preStmt, final Object[] parameters, final ClassCastException e) {
        final ColumnDefinitions variables = codecRegistry == null || parameters == null ? null : preStmt.getVariableDefinitions();

        if (variables != null) {
            final com.datastax.oss.driver.api.core.context.DriverContext context = session.getContext();
            final ProtocolVersion contextVersion = context == null ? null : context.getProtocolVersion();
            final ProtocolVersion protocolVersion = contextVersion == null ? ProtocolVersion.DEFAULT : contextVersion;

            for (int i = 0, size = Math.min(parameters.length, variables.size()); i < size; i++) {
                final Object parameter = parameters[i];
                final ColumnDefinition variable = variables.get(i);

                if (parameter == null || parameter instanceof com.datastax.oss.driver.api.core.metadata.token.Token) {
                    // Encoded without a codec lookup by the value (the column's default codec; a token's own codec).
                    continue;
                } else if (variable == null || variable.getType() == null) {
                    return e;
                }

                final TypeCodec<Object> codec;

                try {
                    codec = codecRegistry.codecFor(variable.getType(), parameter);
                } catch (final ClassCastException lookupFailure) {
                    return parameter instanceof Collection || parameter instanceof Map
                            ? new CodecNotFoundException(e, variable.getType(), GenericType.of(parameter.getClass()))
                            : e;
                } catch (final RuntimeException lookupFailure) {
                    return e;
                }

                try {
                    codec.encode(parameter, protocolVersion);
                } catch (final ClassCastException encodeFailure) {
                    // WHY: for an EMPTY Collection or Map (an empty Map for a UDT column) the driver infers the column type's own
                    // codec (an empty value tells it nothing) without asking whether that codec accepts the value, and the codec's
                    // cast fails: the driver has no codec for the value, as for a Map that names no field of the UDT, which fails
                    // the lookup. A codec that accepts the value and fails itself is rethrown as it is.
                    return (parameter instanceof Collection || parameter instanceof Map) && !acceptsSafely(codec, parameter)
                            ? new CodecNotFoundException(e, variable.getType(), GenericType.of(parameter.getClass()))
                            : e;
                } catch (final RuntimeException encodeFailure) {
                    return e;
                }
            }
        }

        return e;
    }

    // codec.accepts(value), with a codec that fails to answer (its element codec's accepts rejecting an element) read as not
    // accepting the value.
    private static boolean acceptsSafely(final TypeCodec<?> codec, final Object value) {
        try {
            return codec.accepts(value);
        } catch (final RuntimeException e) {
            return false;
        }
    }

    /**
     * Applies this executor's {@code StatementSettings} to the supplied statement and returns the
     * configured statement.
     *
     * <p>Only settings that were explicitly supplied are applied; each unset setting leaves the
     * driver default in place. Because driver 4.x statements are immutable, every {@code setXxx}
     * returns a new instance — hence the result must be used in place of the argument rather than
     * relying on mutation.</p>
     *
     * @param <T> the concrete driver statement type
     * @param stmt the statement to configure; may be null when no setting is applied
     * @return the configured statement, which may be a different instance than {@code stmt}
     * @throws IllegalArgumentException if {@code stmt} is null and at least one setting is configured
     */
    protected <T extends Statement<T>> T configStatement(T stmt) throws IllegalArgumentException {
        if (settings != null) {
            if (settings.consistency() != null || settings.serialConsistency() != null || settings.fetchSize() != null || settings.timeout() != null
                    || settings.traceQuery() != null) {
                N.checkArgNotNull(stmt, cs.stmt);
            }

            if (settings.consistency() != null) {
                stmt = stmt.setConsistencyLevel(settings.consistency());
            }

            if (settings.serialConsistency() != null) {
                stmt = stmt.setSerialConsistencyLevel(settings.serialConsistency());
            }

            if (settings.fetchSize() != null) {
                stmt = stmt.setPageSize(settings.fetchSize());
            }

            if (settings.timeout() != null) {
                stmt = stmt.setTimeout(settings.timeout());
            }

            if (settings.traceQuery() != null) {
                stmt = stmt.setTracing(settings.traceQuery());
            }
        }

        return stmt;
    }

    /**
     * @throws IllegalArgumentException if {@code targetClass} or {@code rs} is null, or a single-value target does not match the result column
     *         count
     * @throws RuntimeException if fetching rows, converting columns, or assigning bean properties fails
     */
    @Override
    protected <T> List<T> toList(final Class<T> targetClass, final ResultSet rs) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return toList(rs, targetClass);
    }

    /**
     * @throws IllegalArgumentException if {@code rs} is null
     * @throws RuntimeException if fetching rows or converting a column to a target property type fails
     */
    @Override
    protected Dataset extractData(final Class<?> targetClass, final ResultSet rs) throws IllegalArgumentException, RuntimeException {
        return extractData(rs, targetClass);
    }

    @Override
    protected <T> Function<Row, T> createRowMapper(final Class<T> rowClass) {
        // A raw-row class (Row.class, Object.class or another supertype of Row) maps a row to itself, as toList returns it, so
        // findFirst/stream/list(Object.class, ...) give the Row, not a one-column row's value (see readRow).
        if (rowClass != null && rowClass.isAssignableFrom(Row.class)) {
            return row -> (T) row;
        }

        return new Function<>() {
            private Function<Row, T> mapper;

            /**
             * @throws RuntimeException if the row does not match the target type, a column cannot be read or converted, or a mapped bean cannot
             *         be populated
             */
            @Override
            public T apply(final Row row) throws RuntimeException {
                if (mapper == null) {
                    mapper = createRowMapper(rowClass, row.getColumnDefinitions());
                }

                return mapper.apply(row);
            }
        };
    }

    /**
     * Adapts a {@code (ColumnDefinitions, Row)} mapper to a plain {@code Function<Row, T>} that passes each row's own column
     * definitions ({@link Row#getColumnDefinitions()}) with it.
     *
     * <p>The rows of one result set do not always share their definitions: driver 4 builds new ones for every response that
     * carries result metadata, so a later page (after a schema change, for example) may have other columns or the same ones in
     * another order (see {@code SameColumns}). The returned function keeps no state and may be shared.</p>
     *
     * @param <T> the mapped result type
     * @param rowMapper the mapper invoked with each row's column definitions and the row
     * @return a row-only function that supplies the column definitions on the mapper's behalf
     */
    protected <T> Function<Row, T> createRowMapper(final BiFunction<ColumnDefinitions, Row, T> rowMapper) {
        // WHY: the definitions of the first row were cached and passed with every later row, so a mapper reading a row of a page
        // with other columns by index or by name through those definitions read the wrong values (or none). The row's own
        // definitions are a field read, so nothing is gained by caching them.
        return new Function<>() {
            /**
             * @throws RuntimeException if reading the row metadata or invoking the supplied row mapper fails
             */
            @Override
            public T apply(final Row row) throws RuntimeException {
                return rowMapper.apply(row.getColumnDefinitions(), row);
            }
        };
    }

    /**
     * @return the converted first column; a {@code NULL} column becomes the default value of {@code targetClass}: the
     *         primitive default, an empty value for Optional/Nullable/OptionalInt-like types, or {@code null} for a
     *         wrapper or other reference type
     * @throws IllegalArgumentException if {@code row} or {@code targetClass} is null
     * @throws RuntimeException if the first column cannot be read or converted to {@code targetClass}
     */
    @Override
    protected <T> T readFirstColumn(final Row row, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(row, cs.row);
        N.checkArgNotNull(targetClass, cs.targetClass);

        return decodeValue(row.getObject(0), targetClass);
    }

    /**
     * Reads the only row and maps it to the requested Java type.
     *
     * @param targetClass the Java type for the row
     * @param resultSet the rows to consume
     * @return the mapped row, or {@code null} when there are no rows; for a single-value {@code targetClass}, a
     *         {@code NULL} column yields the default value of {@code targetClass} (the primitive default for a primitive class
     *         token, an empty value for Optional/Nullable/OptionalInt-like types, or {@code null} for a wrapper or other
     *         reference type)
     * @throws IllegalArgumentException if {@code resultSet} is null
     * @throws RuntimeException if fetching a row fails or its columns cannot be mapped to {@code targetClass}
     * @throws DuplicateResultException if {@code resultSet} contains more than one row
     */
    @Override
    protected <T> T fetchOnlyOne(final Class<T> targetClass, final ResultSet resultSet)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        N.checkArgNotNull(resultSet, cs.resultSet);

        final Iterator<Row> iter = resultSet.iterator();

        if (!iter.hasNext()) {
            return null;
        }

        final Row row = iter.next();

        if (iter.hasNext()) {
            throw new DuplicateResultException();
        }

        return readRow(targetClass, row);
    }

    // setUdtField, with a UdtFieldCodecNotFoundException or UdtFieldValueException for the field's value (a Map below it naming no
    // field of its UDT, a value a field below it rejects) reported as that field's, its path from cqlType extended by the field (see
    // ofField); with namePath (a value bound to a column) so is any other CodecNotFoundException, at every depth below the column.
    // Without it the driver's or a registered codec's own CodecNotFoundException propagates unchanged, as a UDTCodec documents it.
    // WHY: the driver's exception for a value of the wrong type for its field ("[INT <-> java.lang.Long]") named neither the
    // parameter nor the field, and the rejection of a Map for a nested UDT not the path to it.
    // WHY: namePath reaches every nested UDT (setUdtField passes it through toDriverStructValue), not only the column UDT's own
    // fields: a value of the wrong type for inn.street was reported as field 'inn', and a value a field rejects (text that is not
    // base64, a day out of the date range) named neither the path nor the parameter.
    private static void setUdtFieldNamed(final UserDefinedType cqlType, final UdtValue udtValue, final int index, final Object value, final boolean namePath)
            throws IllegalArgumentException, RuntimeException {
        try {
            setUdtField(cqlType, udtValue, index, value, namePath);
        } catch (final CodecNotFoundException e) {
            if (!namePath && !(e instanceof UdtFieldCodecNotFoundException)) {
                throw e;
            }

            throw UdtFieldCodecNotFoundException.ofField(cqlType.getFieldNames().get(index).asInternal(), cqlType.asCql(false, true), e);
        } catch (final UdtFieldValueException e) {
            throw UdtFieldValueException.ofField(cqlType.getFieldNames().get(index).asInternal(), cqlType.asCql(false, true), e);
        } catch (final UdtFieldArithmeticException e) {
            throw e.ofField(cqlType.getFieldNames().get(index).asInternal(), cqlType.asCql(false, true));
        }
    }

    /**
     * Sets one UDT field, with the same fallbacks as ordinary binding when no registered codec accepts the value: a {@code byte[]}
     * or base64 text (a {@code String}, {@code StringBuilder} or {@code StringBuffer}) for a BLOB field, a {@link Date}/{@link Calendar}
     * for a TIME field, and for a TIMESTAMP field any value that
     * {@link #convertValue(Object, Class)} turns into an {@link Instant}: a {@link java.time.LocalDateTime} (in the JVM default
     * time zone), a {@link LocalDate} (the start of that day in the JVM default time zone), a {@link java.time.ZonedDateTime} or
     * {@link java.time.OffsetDateTime}, and also a {@code Date},
     * {@code java.sql.Timestamp}, {@code Calendar} or {@code Long} (epoch milliseconds), as the same value bound to a
     * {@code timestamp} column is converted. Empty text sets the field to {@code null}, as it binds {@code NULL} to a
     * {@code timestamp} column. A value the conversion rejects (other text that is not an instant, whitespace-only text included)
     * and a number that is not a whole number
     * of milliseconds within the {@code long} range (see {@link #isLossyEpochMillis(Object, long)}; a {@code timestamp} column
     * rejects the same numbers) fail with the driver's original {@link CodecNotFoundException}. A wrapper value
     * ({@code Optional}, {@code Nullable}, {@code Holder}, ...) that no registered codec accepts is set as its content. A
     * {@code Map} for a nested UDT field that no codec accepts, and the {@code Map} elements, keys and values for a UDT of a
     * collection field, are written as that UDT (see {@link #toDriverStructValue(Object, DataType, boolean, boolean)}): encoded by a codec the UDT's
     * registry holds for the {@code Map}, or else field by field from the entries named after the fields, as a
     * {@code UDTCodec<Map>} writes one, provided the {@code Map} names at least one field of that UDT; one that names none (an
     * empty {@code Map} too) fails with a {@code CodecNotFoundException} (see
     * {@link #toDriverStructValue(Object, DataType, boolean, boolean)}). Any
     * other {@code Collection} or {@code Map} (also a wrapper's content) that no codec accepts, an empty one of the wrong kind
     * included (an empty {@code Set} for a {@code list<text>} field, an empty {@code Map} for a {@code list} field), fails with a
     * {@code CodecNotFoundException} too (see {@link #udtFieldCodec(CodecRegistry, DataType, Object)}); a collection of the other
     * kind for a {@code list} or {@code set} of a UDT ({@code Set} of {@code UdtValue}s for a {@code list<frozen<udt>>} field) is
     * copied into the field's kind. A {@code List}, {@code Set} or array (not {@code byte[]}) for a {@code vector} field, or for a
     * {@code vector} element, key or value of a collection field, is written as the {@code CqlVector} of its elements converted to
     * the element type (see {@link #toDriverVectorValue}); a lossy element is rejected with an {@code IllegalArgumentException}.
     *
     * @param namePath whether a {@code CodecNotFoundException} for the value of a field of a nested UDT is reported with the field's
     *        path (a value bound to a column, see {@link #setUdtFieldNamed})
     * @throws IllegalArgumentException if text for a BLOB field is not valid base64, or a {@link LocalDate} for a DATE field (or in
     *         a list, set or map of dates) is outside the range of a CQL {@code date} (see {@link #checkDateRange}), or two keys of a
     *         map field are written as the same UDT; below this field the message names the field by its path
     * @throws ArithmeticException if an element of a {@code vector} field is out of the range of its integer element type (the
     *         message names the field, and below this field its path)
     * @throws RuntimeException if no codec supports the field value, the value cannot be encoded, or the field index is invalid
     */
    private static void setUdtField(final UserDefinedType cqlType, final UdtValue udtValue, final int index, final Object value, final boolean namePath)
            throws IllegalArgumentException, RuntimeException {
        if (value == null) {
            udtValue.setToNull(index);
        } else {
            final DataType fieldType = cqlType.getFieldTypes().get(index);
            final CodecRegistry registry = cqlType.getAttachmentPoint().getCodecRegistry();

            if (hasNoCodec(registry, fieldType, value)) {
                // WHY: a nested UDT's field map (the form a UDTCodec<Map> or a Map property reads it in), or a list or set of them,
                // has no codec unless one is registered for it, and the registry's lookup of such a value built an exception for the
                // miss (several microseconds per nested UDT, where its UdtValue is written in well under one). The same conversion
                // as after that miss (below), without asking the registry when it certainly has no codec for the value.
                final Object driverValue = toDriverStructValue(value, fieldType, false, namePath);

                if (driverValue != value) {
                    setUdtField(cqlType, udtValue, index, driverValue, namePath);
                    return;
                }
            }

            final TypeCodec<Object> fieldCodec;

            try {
                fieldCodec = udtFieldCodec(registry, fieldType, value);
            } catch (final CodecNotFoundException e) {
                final Object unwrapped = wrappedValue(value);

                if (unwrapped != NOT_A_WRAPPER) {
                    // Unwrap Optional/Nullable/Holder/OptionalInt-like field values after checking for a wrapper-specific codec,
                    // matching ordinary column binding in toParameterValue.
                    setUdtField(cqlType, udtValue, index, unwrapped, namePath);
                    return;
                }

                if ((value instanceof Map || value instanceof Collection) && containsUdt(fieldType)) {
                    // WHY: a nested UDT's field map, the form a UDTCodec<Map> reads it in (untypedStructValue), also inside a
                    // collection field, is written back as that UDT, field by field by name, as a UDTCodec<Map> writes one.
                    final Object driverValue = toDriverStructValue(value, fieldType, false, namePath);

                    if (driverValue != value) {
                        setUdtField(cqlType, udtValue, index, driverValue, namePath);
                        return;
                    }
                }

                if ((value instanceof Collection || value instanceof Map || isNonByteArray(value)) && containsVector(fieldType)) {
                    // WHY: a vector field (or a list, set or map field holding vectors) given a List<Float> or an array, the form a
                    // vector is read into, failed with CodecNotFoundException, so a UDT read into a bean or a field map could not be
                    // written back; its vectors are written as CqlVectors, as a vector column's value is (toBindValue).
                    final Object driverValue;

                    try {
                        driverValue = toDriverVectorValue(value, fieldType, null, null, index);
                    } catch (final UdtFieldValueException rejection) {
                        throw rejection;
                    } catch (final IllegalArgumentException conversionFailure) {
                        throw new UdtFieldValueException(
                                "Cannot set " + valueClassName(value) + " value to UDT field '" + cqlType.getFieldNames().get(index).asInternal() + "' (index "
                                        + index + ") of CQL type " + fieldType.asCql(false, true) + ": " + conversionFailure.getMessage(),
                                conversionFailure);
                    } catch (final ArithmeticException overflow) {
                        // An element out of the range of an integer element type: named by the field (and, passed up, its path and the
                        // parameter), as a lossy element is; still an ArithmeticException, as for an integer column.
                        throw new UdtFieldArithmeticException("Cannot set " + valueClassName(value) + " value to UDT field '"
                                + cqlType.getFieldNames().get(index).asInternal() + "' (index " + index + ") of CQL type " + fieldType.asCql(false, true)
                                + ": an element is out of the range of its type (" + overflow.getMessage() + ")", overflow);
                    }

                    if (driverValue != value) {
                        setUdtField(cqlType, udtValue, index, driverValue, namePath);
                        return;
                    }
                }

                final int protocolCode = fieldType.getProtocolCode();

                if (value instanceof final byte[] bytes && protocolCode == ProtocolConstants.DataType.BLOB) {
                    // Preserve any registered byte[] codec; otherwise use the driver's native BLOB representation.
                    udtValue.setByteBuffer(index, ByteBuffer.wrap(bytes));
                    return;
                } else if (value instanceof final CharSequence chars && isBlobTextClass(value.getClass()) && protocolCode == ProtocolConstants.DataType.BLOB) {
                    // WHY: the same rule as text bound to a blob column (toBindValue): a String, StringBuilder or StringBuffer is base64,
                    // decoded into a buffer positioned at 0, and text that is not base64 is rejected with a message naming the field
                    // (this failed with CodecNotFoundException, while the column path bound an empty blob).
                    final byte[] bytes;

                    try {
                        bytes = Strings.base64Decode(chars.toString());
                    } catch (final IllegalArgumentException decodeFailure) {
                        throw new UdtFieldValueException("Cannot set text to UDT field '" + cqlType.getFieldNames().get(index).asInternal() + "' (index "
                                + index + ") of CQL type blob: the text is not valid base64 (" + decodeFailure.getMessage() + ")", decodeFailure);
                    }

                    udtValue.setByteBuffer(index, ByteBuffer.wrap(bytes));
                    return;
                } else if ((value instanceof Date || value instanceof Calendar) && protocolCode == ProtocolConstants.DataType.TIME) {
                    // Match ordinary TIME binding for legacy temporal values after registered codec lookup fails.
                    // Serialization stays outside this catch so a registered codec's failure is never replaced by a fallback.
                    udtValue.setLocalTime(index, convertValue(value, LocalTime.class));
                    return;
                } else if (protocolCode == ProtocolConstants.DataType.TIMESTAMP) {
                    // WHY: match ordinary TIMESTAMP binding (convertValue) for every value the driver has no codec for: the java.time
                    // date-time types, and also Date, java.sql.Timestamp, Calendar and Long (epoch milliseconds), which bound to a
                    // timestamp column convert but as a UDT field failed with CodecNotFoundException. Reject ByteBuffer and a number
                    // that is not a whole number of milliseconds within the long range (fractional, NaN, infinite or overflowing:
                    // see isLossyEpochMillis; toBindValue rejects the same numbers for a timestamp column) with the driver's original
                    // CodecNotFoundException.
                    final Instant instant;

                    try {
                        instant = convertValue(value, Instant.class);
                    } catch (final ClassCastException | IllegalArgumentException | ArithmeticException | ParsingException
                            | java.time.DateTimeException conversionFailure) {
                        e.addSuppressed(conversionFailure);
                        throw e;
                    }

                    if (instant == null) {
                        // WHY: empty text converts to null; it was rejected here (CodecNotFoundException) while the same text
                        // bound to a timestamp column binds NULL, as such a field also did in earlier versions. Set the field to null.
                        udtValue.setToNull(index);
                        return;
                    } else if (isLossyEpochMillis(value, instant.toEpochMilli())) {
                        throw e;
                    }

                    udtValue.setInstant(index, instant);
                    return;
                }

                throw e;
            }

            // WHY: a LocalDate for a date field (or in a list, set or map of dates) is encoded by the driver's date codec, which
            // wraps a day outside the int range; reject it as a date column does (see checkDateRange).
            if (mayHoldDate(value)) {
                checkDateRange(fieldType, value, fieldType, false,
                        () -> "UDT field '" + cqlType.getFieldNames().get(index).asInternal() + "' (index " + index + ")");
            }

            udtValue.set(index, value, fieldCodec);
        }
    }

    /**
     * Returns the driver form of {@code value}, a UDT field value (or an element, key or value of one) of CQL type {@code cqlType}
     * that no codec accepts: the form a {@code UDTCodec<Map>} reads a nested UDT in (see {@link #untypedStructValue}) written back.
     * A {@code Map} for a UDT is that UDT: encoded by a codec the UDT's registry holds for it and the {@code Map} (a registered
     * {@code MappingCodec<UdtValue, Map>}, for example; a codec that does not accept the {@code Map} is not used), or else, if it
     * has an entry named after at least one of the UDT's fields (see {@link #isUdtFieldMap(DataType, Map)}), built field by field,
     * each field set from the entry named exactly after it ({@code null} without one), as a {@code UDTCodec<Map>} writes one; a
     * collection or map whose CQL type holds a UDT is a copy with its elements, keys and values so converted, or {@code value}
     * itself when none changed: an {@code ArrayList} for a {@code list} type, keeping every element (also of a {@code Set} given for
     * it), a {@code LinkedHashSet} for a {@code set} type (elements written as equal UDTs are one element, as in any set), and a
     * {@code LinkedHashMap} for a {@code map} type, in the value's iteration order. Any other
     * value is returned unchanged. Entries of the {@code Map} that name no field are ignored; a name is matched exactly, by the
     * field's internal (case-sensitive) name.
     *
     * <p>A {@code Map} that no codec accepts and that names none of the UDT's fields (an empty one included) is rejected at every
     * depth (a nested UDT field, the fields of that UDT, ...), except that with {@code columnValue} (the value is bound to a
     * column, see {@link #toStructBindValue}) such a {@code Map} where the column itself takes the UDT (the column's UDT, or a UDT
     * element, key or value of its collection) is returned unchanged, for the driver to reject.</p>
     *
     * @param namePath whether a {@code CodecNotFoundException} for a field value at any depth is reported with the field's path (a
     *        value bound to a column); without it the driver's or a registered codec's own exception propagates unchanged
     * @throws CodecNotFoundException if a field value has no codec (with {@code namePath} the message names the field by its path),
     *         or a {@code Map} below the column names no field of its UDT (the message names the field by its path)
     * @throws IllegalArgumentException if a field value is rejected (see {@link #setUdtField}; the message names the field by its
     *         path), or two keys of a map are written as the same key (two field maps that write equal UDTs), which would lose an
     *         entry
     * @throws RuntimeException if a nested field value cannot be set, or a registered codec fails to encode the {@code Map}
     */
    private static Object toDriverStructValue(final Object value, final DataType cqlType, final boolean columnValue, final boolean namePath)
            throws RuntimeException {
        if (value == null || cqlType == null) {
            return value;
        } else if (cqlType instanceof final UserDefinedType userType) {
            if (!(value instanceof final Map<?, ?> map)) {
                return value;
            }

            // WHY: a codec registered for the UDT and the Map takes precedence. For a Map element, key or value of a collection
            // field the registry's lookup of the whole collection fails (its inference casts the UDT type to a container type), so
            // without this lookup by the element itself the field-by-field rule wrote a registered codec's Map ({A=5}) as a UDT of
            // NULL fields, silently. The codec's bytes are decoded as the driver's UdtValue, which the collection codec writes.
            final com.datastax.oss.driver.api.core.detach.AttachmentPoint attachmentPoint = userType.getAttachmentPoint();
            final TypeCodec<Object> registered = registeredCodec(attachmentPoint.getCodecRegistry(), userType, map);

            if (registered != null) {
                final ProtocolVersion protocolVersion = attachmentPoint.getProtocolVersion();

                return TypeCodecs.udtOf(userType).decode(registered.encode(map, protocolVersion), protocolVersion);
            }

            // WHY: a Map that names none of the UDT's fields (an empty one, a field name in another case, a typo) is no value of it:
            // written field by field it silently stored a UDT of NULL fields over the one in the row. Where a COLUMN takes the UDT it
            // is left as it is, and the driver rejects it; at any other depth (a nested UDT field, a UDT element, key or value of a
            // collection field) it is rejected here. A UDT read into a Map names every field (a null one too), so it is written back.
            if (!isUdtFieldMap(userType, map)) {
                if (columnValue) {
                    return value;
                }

                throw UdtFieldCodecNotFoundException.noFieldMap(userType, userType.asCql(false, true), map);
            }

            final UdtValue nested = userType.newValue();
            final List<CqlIdentifier> fieldNames = userType.getFieldNames();

            for (int i = 0, size = fieldNames.size(); i < size; i++) {
                // getSafely: a Map that cannot hold String keys (a TreeMap of Integer keys) has no entry for any field.
                setUdtFieldNamed(userType, nested, i, getSafely(map, fieldNames.get(i).asInternal()), namePath);
            }

            return nested;
        } else if (!containsUdt(cqlType)) {
            return value;
        } else if (value instanceof final Collection<?> collection) {
            final DataType elementType = cqlType instanceof final com.datastax.oss.driver.api.core.type.ListType listType ? listType.getElementType()
                    : cqlType instanceof final com.datastax.oss.driver.api.core.type.SetType setType ? setType.getElementType() : null;
            final List<Object> converted = new ArrayList<>(collection.size());
            boolean changed = false;

            for (final Object element : collection) {
                final Object driverElement = toDriverStructValue(element, elementType, columnValue, namePath);
                changed |= driverElement != element;
                converted.add(driverElement);
            }

            // WHY: by the kind of the CQL type, not of the value: a Set of field maps given for a LIST (a Set property, a
            // LinkedHashSet in a field map) was rebuilt as a LinkedHashSet of UDT values, so two maps writing equal UDTs (differing
            // only in entries that name no field, or one mapping a field to null where the other omits it) became one element and
            // the list silently lost the other. A list keeps every element; only a set merges equal ones (set semantics).
            // WHY: and a collection of the other kind is copied even when no element changed (a Set of UdtValues for a list field,
            // a List for a set field), which no codec accepts as it is (CodecNotFoundException), as the column path converts it.
            final boolean setType = cqlType instanceof com.datastax.oss.driver.api.core.type.SetType;
            final boolean sameKind = setType ? value instanceof Set
                    : !(cqlType instanceof com.datastax.oss.driver.api.core.type.ListType) || value instanceof List;

            return !changed && sameKind ? value : setType ? new LinkedHashSet<>(converted) : converted;
        } else if (value instanceof final Map<?, ?> map && cqlType instanceof final com.datastax.oss.driver.api.core.type.MapType mapType) {
            final Map<Object, Object> converted = N.newLinkedHashMap(map.size());
            Map<Object, Object> sourceKeys = null; // the given key of each converted key that differs from it
            boolean changed = false;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object driverKey = toDriverStructValue(entry.getKey(), mapType.getKeyType(), columnValue, namePath);
                final Object driverValue = toDriverStructValue(entry.getValue(), mapType.getValueType(), columnValue, namePath);
                changed |= driverKey != entry.getKey() || driverValue != entry.getValue();

                // WHY: two keys written as the same key (two field maps writing equal UDTs) kept only the last entry, silently.
                if (converted.containsKey(driverKey)) {
                    throw duplicateMapKey(mapType, sourceKeys == null ? driverKey : sourceKeys.getOrDefault(driverKey, driverKey), entry.getKey(), driverKey);
                } else if (driverKey != entry.getKey()) {
                    (sourceKeys == null ? sourceKeys = new HashMap<>() : sourceKeys).put(driverKey, entry.getKey());
                }

                converted.put(driverKey, driverValue);
            }

            return changed ? converted : value;
        }

        return value;
    }

    // The rejection of a map whose keys first and second are both written as the key driverKey of the CQL map type mapType.
    private static UdtFieldValueException duplicateMapKey(final DataType mapType, final Object first, final Object second, final Object driverKey) {
        return new UdtFieldValueException("the map keys " + keyText(first) + " and " + keyText(second) + " are both written as the key " + keyText(driverKey)
                + " of " + mapType.asCql(false, true) + ", so one of their entries would be lost", null);
    }

    // A map key for a message: a UDT or tuple value as its CQL text and an array as its elements (their toString() is their
    // identity), any other value as its text.
    private static String keyText(final Object key) {
        return key instanceof final UdtValue udtValue ? udtValue.getFormattedContents()
                : key instanceof final TupleValue tupleValue ? tupleValue.getFormattedContents()
                        : key != null && key.getClass().isArray() ? N.toString(key) : String.valueOf(key);
    }

    // The codec registry holds for cqlType and value, or null when it has none (a failed inference included) or the codec it
    // returns does not accept value.
    // WHY: for an EMPTY map the registry infers the Java type from the CQL type and returns the UDT's own UdtValue codec without
    // checking the value (see acceptsScalarCodec), so an empty Map for a UDT (a nested UDT field, or a UDT element, key or value
    // of a collection field) was encoded by it and failed with ClassCastException instead of taking the rule of a Map with no
    // entry named after a field (see toDriverStructValue).
    private static TypeCodec<Object> registeredCodec(final CodecRegistry registry, final DataType cqlType, final Object value) {
        try {
            if (hasNoCodec(registry, cqlType, value)) {
                // A field map no codec is registered for (the common case): no lookup, which builds an exception for the miss.
                return null;
            }

            final TypeCodec<Object> codec = registry.codecFor(cqlType, value);

            return codec != null && codecAccepts(codec, value) ? codec : null;
        } catch (final CodecNotFoundException | IllegalArgumentException | ClassCastException e) {
            return null;
        }
    }

    // registry.codecFor(fieldType, value), with a Collection or Map value no codec accepts reported as a CodecNotFoundException.
    // WHY: for such a value the registry infers a codec from its first element (key and value): it casts the field type to
    // the container type it expects (ClassCastException for a List or Map for a text field, a List for a map or set field) and
    // rejects a null first element (IllegalArgumentException). setUdtField's fallbacks (unwrapping, the blob, time and timestamp
    // rules) apply only to a CodecNotFoundException, so Optional.of(List.of(1)) for a text field, which earlier versions reported
    // as that exception, failed with ClassCastException after the unwrapping, and a bare List with it as well. Any other
    // exception, and one for a value of another kind, propagates.
    // WHY: a codec returned for a Collection or Map value must also accept it. For an EMPTY collection or map, and for one whose
    // first element (key or value) is an empty map for a UDT, the registry infers the Java type from the CQL type and returns
    // the field's own codec without checking the value (see acceptsScalarCodec), so an empty Map for a nested UDT field, a list
    // whose first element is an empty Map for a list<frozen<udt>> field, and an empty Set for a list<text> field (an empty List
    // for a set<int> field, an empty Map for a list field) were encoded by it and failed with ClassCastException or
    // IllegalArgumentException instead of taking the CodecNotFoundException fallbacks (a Map for a UDT is written field by field).
    private static TypeCodec<Object> udtFieldCodec(final CodecRegistry registry, final DataType fieldType, final Object value) {
        try {
            final TypeCodec<Object> codec = registry.codecFor(fieldType, value);

            if ((value instanceof Collection || value instanceof Map) && !codecAccepts(codec, value)) {
                throw new CodecNotFoundException(fieldType, GenericType.of(value.getClass()));
            }

            return codec;
        } catch (final IllegalArgumentException | ClassCastException e) {
            if (value instanceof Collection || value instanceof Map) {
                throw new CodecNotFoundException(e, fieldType, GenericType.of(value.getClass()));
            }

            throw e;
        }
    }

    /**
     * Abstract base class for creating custom User Defined Type (UDT) codecs.
     *
     * <p>This class provides a framework for encoding and decoding Cassandra UDTs to/from Java objects.
     * Subclasses must implement the abstract conversion methods between {@link UdtValue} and the
     * target Java type {@code T}: {@link #serialize(Object)} (Java &rarr; UDT) and
     * {@link #deserialize(UdtValue)} (UDT &rarr; Java). The driver-facing {@link #encode} and
     * {@link #decode} methods delegate to these abstract methods via the underlying
     * {@link TypeCodecs#udtOf udt-of} codec.</p>
     *
     * <p>Note that the positional collection mapping described on {@link #create(UserDefinedType, Class)}
     * is a property of the codec that factory returns; a hand-written subclass supplies its own
     * {@code serialize} and is not bound by it. A raw {@link UdtValue} passed to {@link #encode} or {@link #format} is handed
     * to the driver's own UDT codec unchanged, which bypasses a subclass's {@code serialize(T)} when {@code T} is a supertype of
     * the driver value (for example a {@code UDTCodec<Object>}).</p>
     *
     * @param <T> the Java type to encode/decode
     */
    public abstract static class UDTCodec<T> implements TypeCodec<T> {

        private final UserDefinedType cqlType;
        private final GenericType<T> javaType;
        private final TypeCodec<UdtValue> udtValueTypeCodec;

        /**
         * Constructs a {@code UDTCodec} bound to the given UDT definition and target Java class.
         *
         * @param cqlType the Cassandra User Defined Type this codec serializes against
         * @param javaClazz the Java class this codec marshals to/from {@code cqlType}
         * @throws IllegalArgumentException if {@code javaClazz} is {@code null}
         */
        protected UDTCodec(final UserDefinedType cqlType, final Class<T> javaClazz) throws IllegalArgumentException {
            N.checkArgNotNull(javaClazz, cs.javaClazz);

            this.cqlType = cqlType;
            javaType = GenericType.of(javaClazz);
            udtValueTypeCodec = TypeCodecs.udtOf(cqlType);
        }

        /**
         * Creates a new instance of a UDTCodec for the specified User Defined Type (UDT) and Java class.
         *
         * <p>This method generates a custom codec for mapping a Cassandra UDT to a Java class.
         * The codec handles serialization and deserialization between the UDT and the Java object.
         * It is particularly useful for working with complex UDTs in Cassandra.</p>
         *
         * <p>When {@code javaClazz} is a {@link Collection} type, values are mapped positionally in UDT
         * field order. A collection may omit trailing fields, which remain {@code null}; a collection with
         * more elements than the UDT has fields is rejected.</p>
         *
         * <p>When {@code javaClazz} is a {@link Map} type, a value is written from the entries keyed by the exact (internal)
         * field names, a missing field being written as {@code null} and other entries ignored, and decodes to a map keyed
         * by the field names, each field value as a {@code Map<String, Object>} bean property of the UDT holds it: a nested UDT
         * (also one in a collection field) is its own field map (a {@code LinkedHashMap}), which, like any {@code Map} no codec
         * accepts for a nested UDT field, is written back as that UDT field by field. When it is a bean class, each field is bound to the property of that name (matched
         * case-insensitively or in its snake_case form, as {@link CassandraExecutor#toEntity(Row, Class)} matches a column)
         * or to the property declaring it as its {@code @Column} name. A field without a matching property is written as
         * {@code null} and ignored when decoding; a read-only (for example getter-only) property is written from its getter
         * but ignored when decoding. A field value decoded into a bean property is converted as
         * {@link CassandraExecutor#toEntity(Row, Class)} converts a column value, including the elements of a collection or map
         * field read into a parameterized collection, map or object-array property.</p>
         *
         * <p>An entity property that holds a bean value of this codec (or a collection of them) must be annotated with
         * {@code @Column} for the entity operations to write and read it: a bean-typed property without it is a sub-entity, which
         * an entity {@code insert} or {@code update} and a query selecting all properties leave out without an error (see
         * <i>Entity-to-CQL mapping</i> in {@link CassandraExecutorBase}).</p>
         *
         * <p>A {@code byte[]} field value is accepted for a CQL {@code blob}. A registered codec for that
         * Java type takes precedence; otherwise the bytes are wrapped in a {@link ByteBuffer} for the
         * driver's standard BLOB codec. A {@code String}, {@code StringBuilder} or {@code StringBuffer} field value for a {@code blob}
         * is likewise accepted as base64 text, as such text bound to a {@code blob} column is: it is decoded into the field's
         * bytes, and text that is not valid base64 is rejected with an {@link IllegalArgumentException}. Blob fields decoded into
         * {@code byte[]} bean properties are
         * copied from the buffer's remaining bytes, and those decoded into {@code String} bean properties are the base64 text of
         * those bytes.</p>
         *
         * <p>A CQL {@code time} field accepts the driver's native {@link LocalTime}, as well as {@link Date}
         * (including {@code java.sql.Time} and {@code java.sql.Timestamp}) and {@link Calendar} values.
         * Registered codecs take precedence, and failures from their serializers propagate unchanged. If no
         * registered codec accepts a {@code Date} or {@code Calendar} value, it is converted to {@code LocalTime}
         * the same way ordinary parameter binding converts it. Unlike ordinary binding, ISO time strings and
         * epoch-millisecond numbers are rejected unless a registered codec accepts them. Dates use the JVM default
         * zone captured when Abacus's {@link com.landawn.abacus.type.AbstractTemporalType} is initialized;
         * calendars use their own zone. Milliseconds are preserved, and {@code Timestamp} values retain
         * nanoseconds. Maps and collections decode TIME fields to {@code LocalTime}. Bean properties of {@code Date}
         * (including {@code java.sql.Time} and {@code java.sql.Timestamp}), {@code Calendar}, and the zoned or local
         * {@code java.time} date-time types receive that time of day on 1970-01-01 in the current JVM default zone. A
         * {@code Date} or {@code Calendar} written from such a property therefore reads back with the same local time of day
         * while the JVM default zone is unchanged; the date part is not stored. The {@code java.time} date-time types are not
         * accepted when writing a TIME field unless a registered codec accepts them. {@code java.sql.Time} properties retain
         * millisecond precision and {@code Timestamp} properties nanoseconds.</p>
         *
         * <p>A CQL {@code timestamp} field accepts the driver's native {@link Instant}. If no registered codec accepts another
         * value, it is converted to an {@code Instant} as a value bound to a {@code timestamp} column is: a
         * {@code LocalDateTime} or {@code LocalDate} in the JVM default zone (a {@code LocalDate} as the start of that day), a
         * {@code ZonedDateTime} or {@code OffsetDateTime} as the instant it denotes, a {@link Date} (including
         * {@code java.sql.Timestamp}) or {@link Calendar} as its instant, a {@code Long} (or another whole number) as epoch
         * milliseconds, and ISO-8601 instant text; empty text is {@code null} (as it binds {@code NULL} to a {@code timestamp}
         * column); a value that conversion rejects (whitespace-only text included) and a number with a fractional
         * part, {@code NaN}, infinite or beyond the {@code long} range fail with the driver's {@link CodecNotFoundException} (the
         * same numbers bound to a {@code timestamp} column are rejected with {@link IllegalArgumentException}). Maps and
         * collections decode TIMESTAMP fields to {@code Instant}; bean properties receive the instant converted as a
         * {@code timestamp} column is read (a {@code java.time} property in the JVM default zone).</p>
         *
         * <p>A field value in a wrapper ({@code java.util.Optional}, {@code OptionalInt}, {@code OptionalLong} or
         * {@code OptionalDouble}, an abacus {@code Optional}, {@code Nullable}, primitive {@code Optional} or {@code Holder})
         * that no registered codec accepts is written as its content by these rules, and as {@code null} when it is empty, as
         * such a wrapper bound to a column is.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UserDefinedType userType = session.getMetadata()
         *     .getKeyspace("my_keyspace")
         *     .flatMap(ks -> ks.getUserDefinedType("my_udt"))
         *     .orElseThrow(() -> new IllegalArgumentException("UDT not found"));
         *
         * UDTCodec<MyClass> codec = UDTCodec.create(userType, MyClass.class); // returns a codec marshaling MyClass to/from the UDT
         * }</pre>
         *
         * <p>The returned codec rejects unsupported Java types and collections with more elements than UDT
         * fields when encoding or decoding a non-null value. A {@code Map} (the value of a {@code Map} codec, or one given for a
         * nested UDT field or a UDT element, key or value of a collection field, at any depth) is written as its UDT only if it
         * names at least one of that UDT's fields (exactly, case-sensitively); one that names none, an empty one included, is
         * rejected with a {@link CodecNotFoundException} whose message names the field, instead of being written as a UDT of
         * {@code null} fields. A {@code Map} this codec decodes names every field, so it is encoded back.</p>
         *
         * @param <T> the type of the Java class to map the UDT to
         * @param userType the Cassandra User Defined Type to map
         * @param javaClazz the Java class to map the UDT to
         * @return a new instance of {@link UDTCodec} for the specified UDT and Java class
         * @throws IllegalArgumentException if {@code javaClazz} is {@code null}
         */
        public static <T> UDTCodec<T> create(final UserDefinedType userType, final Class<T> javaClazz) throws IllegalArgumentException {
            return new UDTCodec<>(userType, javaClazz) {
                // The UDT definition and Java class are fixed for this codec, so the field names and, for a bean, the
                // property bound to each field (this codec's own UdtBeanBinding; toStructValue uses the same class through its
                // cache) are resolved once instead of for every encoded or decoded value. Both are published through immutable
                // objects (a benign race only repeats the identical resolution); the bean resolution is redone if ParserUtil hands
                // out a different (refreshed) BeanInfo.
                private List<String> fieldNames;
                private volatile UdtBeanBinding beanBinding;

                private List<String> fieldNames() {
                    List<String> result = fieldNames;

                    if (result == null) {
                        result = userType.getFieldNames().stream().map(CqlIdentifier::asInternal).toList();
                        fieldNames = result;
                    }

                    return result;
                }

                private UdtBeanBinding beanBinding() {
                    UdtBeanBinding result = beanBinding;

                    if (result == null) {
                        result = new UdtBeanBinding(javaClazz, fieldNames());
                        beanBinding = result;
                    }

                    return result;
                }

                private PropInfo[] fieldPropInfos(final BeanInfo beanInfo) {
                    return beanBinding().propInfos(beanInfo);
                }

                /**
                 * @throws IllegalArgumentException if the UDT value is non-null and the configured Java type is neither a collection, map, nor bean,
                 *         or a map or collection type rejects a field value (a {@code NULL} field in a {@code ConcurrentHashMap} or an
                 *         {@code ArrayBlockingQueue}, or values a {@code TreeSet} cannot compare, for example)
                 * @throws RuntimeException if reading a UDT field, creating the target object, or assigning a bean property fails
                 */
                @Override
                protected T deserialize(final UdtValue udtValue) throws IllegalArgumentException, RuntimeException {
                    if (udtValue == null) {
                        return null;
                    }

                    final int size = userType.getFieldNames().size();

                    if (Collection.class.isAssignableFrom(javaClazz)) {
                        final Collection<Object> coll = N.newCollection((Class<Collection<Object>>) javaClazz, size);
                        final List<String> fieldNames = fieldNames();

                        for (int i = 0; i < size; i++) {
                            addRowValue(coll, "Field", fieldNames.get(i), udtValue.getObject(i));
                        }

                        // An immutable collection class gets a converted copy of the filled stand-in (see asRowClass).
                        return asRowClass(coll, javaClazz);
                    } else if (Map.class.isAssignableFrom(javaClazz)) {
                        final Map<String, Object> map = N.newMap((Class<Map<String, Object>>) javaClazz, size);
                        final List<String> fieldNames = fieldNames();

                        final List<DataType> fieldTypes = userType.getFieldTypes();

                        // Fields are read by position: the driver's getObject(String) treats the name as CQL (case-insensitive
                        // unless quoted), so of two fields differing only by case both would read the first one's value.
                        // WHY: each field value as a UDT read into a Map<String, Object> property holds it (untypedStructValue):
                        // a nested UDT, also one in a collection field, is its own field map, where the raw UdtValue made a registered
                        // UDTCodec<Map> read the same UDT otherwise than the unregistered path and the driver 3 executor. serialize
                        // (setUdtField) writes such a map back as that UDT.
                        for (int i = 0; i < size; i++) {
                            putRowValue(map, "Field", fieldNames.get(i), untypedStructValue(udtValue.getObject(i), fieldTypes.get(i)));
                        }

                        // An immutable map class gets a converted copy of the filled stand-in (see asRowClass).
                        return asRowClass(map, javaClazz);
                    } else if (Beans.isBeanClass(javaClazz)) {
                        // Read by position for the same reason as the Map branch above (see UdtBeanBinding.read).
                        return (T) beanBinding().read(udtValue);
                    } else {
                        throw new IllegalArgumentException(
                                "Invalid Java class type: " + ClassUtil.getCanonicalClassName(javaClazz) + ". Expected: Collection, Map, or Bean class");
                    }
                }

                /**
                 * @throws IllegalArgumentException if the non-null value has an unsupported Java type, a collection has more elements than UDT
                 *         fields, a field rejects its value (text that is not valid base64 for a {@code blob} field, a day outside the
                 *         range of a CQL {@code date}; the message names the field by its path), or two keys of a {@code map} field are
                 *         written as the same UDT
                 * @throws CodecNotFoundException if a field value has no codec (the driver's or a registered codec's own
                 *         exception), or a {@code Map} (the value itself, or one for a nested UDT, at any depth) names no field of
                 *         its UDT (the message names the field by its path)
                 * @throws RuntimeException if reading a bean property, resolving a field codec, or encoding a field value fails
                 */
                @Override
                protected UdtValue serialize(final T value) throws IllegalArgumentException, RuntimeException {
                    if (value == null) {
                        return null;
                    }

                    final UdtValue udtValue = newUDTValue();

                    // WHY: dispatch on the codec's declared class javaClazz, as deserialize must (it has no value to inspect), so
                    // encode accepts exactly the shapes decode produces. Earlier versions dispatched on the value's runtime class: a
                    // UDTCodec<Object> encoded a List or Map value field by field, yet decoding it threw "Invalid Java class type".
                    if (Collection.class.isAssignableFrom(javaClazz)) {
                        final Collection<Object> coll = (Collection<Object>) value;

                        if (coll.size() > userType.getFieldNames().size()) {
                            throw new IllegalArgumentException("Collection size cannot exceed UDT field count: expected at most "
                                    + userType.getFieldNames().size() + " but got " + coll.size());
                        }

                        int idx = 0;

                        for (final Object val : coll) {
                            setUdtFieldNamed(userType, udtValue, idx++, val, false);
                        }
                    } else if (Map.class.isAssignableFrom(javaClazz)) {
                        final Map<String, Object> map = (Map<String, Object>) value;

                        // WHY: a Map that names none of the UDT's fields (an empty one, a field name in another case, a typo) was
                        // written as a UDT of NULL fields, silently replacing the stored one; it is rejected, as at every depth of a
                        // UDT value (see toDriverStructValue). A UDT this codec reads names every field, so it is written back.
                        if (!isUdtFieldMap(userType, map)) {
                            throw UdtFieldCodecNotFoundException.noFieldMap(userType, userType.asCql(false, true), map);
                        }

                        final List<String> fieldNames = fieldNames();
                        int idx = 0;

                        for (final String fieldName : fieldNames) {
                            setUdtFieldNamed(userType, udtValue, idx++, getSafely(map, fieldName), false);
                        }
                    } else if (Beans.isBeanClass(javaClazz)) {
                        final BeanInfo beanInfo = ParserUtil.getBeanInfo(javaClazz);
                        //noinspection UnnecessaryLocalVariable
                        final Object bean = value;
                        final PropInfo[] propInfos = fieldPropInfos(beanInfo);
                        PropInfo propInfo = null;

                        for (int idx = 0; idx < propInfos.length; idx++) {
                            propInfo = propInfos[idx];

                            setUdtFieldNamed(userType, udtValue, idx, propInfo == null ? null : propInfo.getPropValue(bean), false);
                        }
                    } else {
                        throw new IllegalArgumentException(
                                "Invalid Java class type: " + ClassUtil.getCanonicalClassName(javaClazz) + ". Expected: Collection, Map, or Bean class");
                    }

                    return udtValue;
                }
            };
        }

        /**
         * Creates a new instance of a UDTCodec for the specified User Defined Type (UDT) and Java class.
         *
         * <p>This method generates a custom codec for mapping a Cassandra UDT to a Java class.
         * The codec handles serialization and deserialization between the UDT and the Java object.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<MyClass> codec = UDTCodec.create(session, "my_keyspace", "my_udt", MyClass.class); // resolves the UDT via session metadata
         * // throws NoSuchElementException if the keyspace or the UDT does not exist (orElseThrow)
         * }</pre>
         *
         * @param <T> the type of the Java class to map the UDT to
         * @param session the Cassandra Session to use for metadata retrieval
         * @param keySpace the keyspace containing the UDT
         * @param userTypeName the name of the User Defined Type (UDT)
         * @param javaClazz the Java class to map the UDT to
         * @return a new instance of {@link UDTCodec} for the specified UDT and Java class
         * @throws IllegalArgumentException if {@code session}, {@code keySpace}, {@code userTypeName}, or
         *         {@code javaClazz} is {@code null}, or {@code keySpace} or {@code userTypeName} is an unquoted CQL
         *         identifier that requires double quotes
         * @throws NoSuchElementException if {@code keySpace} or the named user type cannot be
         *         found in the session metadata
         */
        public static <T> UDTCodec<T> create(final Session session, final String keySpace, final String userTypeName, final Class<T> javaClazz)
                throws IllegalArgumentException, NoSuchElementException {
            N.checkArgNotNull(session, cs.session);
            N.checkArgNotNull(keySpace, cs.keySpace);
            N.checkArgNotNull(userTypeName, cs.userTypeName);
            N.checkArgNotNull(javaClazz, cs.javaClazz);

            return create(session.getMetadata().getKeyspace(keySpace).orElseThrow().getUserDefinedType(userTypeName).orElseThrow(), javaClazz);
        }

        /**
         * Serializes the given value to a ByteBuffer using the UDT codec.
         *
         * <p>This method is deprecated. Use {@link #encode(Object, ProtocolVersion)} instead; this
         * overload simply forwards to {@code encode}.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * ByteBuffer bytes = codec.serialize(new Address("123 Main St"), ProtocolVersion.V4); // delegates to encode(...)
         *
         * ByteBuffer none = codec.serialize(null, ProtocolVersion.V4);                        // returns null for a null value
         * }</pre>
         *
         * @param value the value to serialize
         * @param protocolVersion the protocol version to use for serialization
         * @return a ByteBuffer containing the serialized value, or {@code null} for a {@code null} value
         * @deprecated Use {@link #encode(Object, ProtocolVersion)} instead.
         * @throws IllegalArgumentException if the non-null value cannot be mapped to this UDT, including an unsupported Java type,
         *         a collection with more elements than UDT fields, or text for a {@code blob} field that is not valid base64
         * @throws CodecNotFoundException if neither a registered codec nor a supported BLOB, TIME or TIMESTAMP conversion can map a non-null
         *         field value to its CQL type, or a field codec reports a missing codec while serializing
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Deprecated
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion)
                throws IllegalArgumentException, CodecNotFoundException, RuntimeException {
            return encode(value, protocolVersion);
        }

        /**
         * Deserializes the given ByteBuffer to a value using the UDT codec.
         *
         * <p>This method is deprecated. Use {@link #decode(ByteBuffer, ProtocolVersion)} instead; this
         * overload simply forwards to {@code decode}.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * ByteBuffer bytes = codec.encode(new Address("123 Main St"), ProtocolVersion.V4);
         * Address address = codec.deserialize(bytes, ProtocolVersion.V4); // delegates to decode(...); reconstructs the Address
         *
         * Address none = codec.deserialize(null, ProtocolVersion.V4);     // returns null for a null payload
         * }</pre>
         *
         * @param bytes the ByteBuffer containing the serialized value
         * @param protocolVersion the protocol version to use for deserialization
         * @return the deserialized value, or {@code null} for a {@code null} payload
         * @deprecated Use {@link #decode(ByteBuffer, ProtocolVersion)} instead.
         * @throws IllegalArgumentException if the input cannot be decoded as this UDT or the non-null UDT cannot be mapped to the configured Java type
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Deprecated
        public T deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) throws IllegalArgumentException, RuntimeException {
            return decode(bytes, protocolVersion);
        }

        /**
         * Encodes the given value to a ByteBuffer using the UDT codec.
         *
         * <p>This method encodes the value into a ByteBuffer suitable for storage in Cassandra. The Java
         * value is first converted to a {@link UdtValue} via the subclass {@code serialize(T)} and then
         * encoded by the underlying UDT codec. A raw driver {@link UdtValue} is passed to the underlying UDT codec
         * unchanged, without being mapped as a {@code T}. The driver itself never hands one to this codec (a row's field is
         * decoded to {@code T} through this codec, and {@code setUdtValue} resolves a codec by the {@code UdtValue} Java type),
         * but caller code that resolves {@code CodecRegistry.codecFor(DataType)} for this user type itself, which returns
         * this registered codec, and passes it a value read from a row reaches this method with one.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * ByteBuffer bytes = codec.encode(new Address("123 Main St"), ProtocolVersion.V4); // returns the UDT binary form
         *
         * ByteBuffer none = codec.encode(null, ProtocolVersion.V4);                        // returns null for a null value
         * }</pre>
         *
         * @param value the value to encode: a {@code T}, or a raw {@link UdtValue} of this codec's user type passed by caller code
         *        that resolved this codec by CQL type itself
         * @param protocolVersion the protocol version to use for encoding
         * @return a ByteBuffer containing the encoded value, or {@code null} for a {@code null} value
         * @throws IllegalArgumentException if the non-null value cannot be mapped to this UDT, including an unsupported Java type,
         *         a collection with more elements than UDT fields, or text for a {@code blob} field that is not valid base64
         * @throws CodecNotFoundException if neither a registered codec nor a supported BLOB, TIME or TIMESTAMP conversion can map a non-null
         *         field value to its CQL type, or a field codec reports a missing codec while serializing
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public ByteBuffer encode(final T value, final ProtocolVersion protocolVersion)
                throws IllegalArgumentException, CodecNotFoundException, RuntimeException {
            // WHY: as in format(T), the registry's codecFor(DataType) returns this registered codec for its user type, so caller code
            // that resolves the codec by CQL type itself can hand it a raw UdtValue read from a row (the driver never does: getObject
            // decodes a field to T through this codec, and setUdtValue/getFormattedContents look a codec up by the UdtValue Java type,
            // skipping this one); serialize(value) cast it to T and threw ClassCastException. A driver value already has the UDT
            // shape: the driver's UDT codec encodes it.
            if (value instanceof final UdtValue udtValue) {
                return udtValueTypeCodec.encode(udtValue, protocolVersion);
            }

            return udtValueTypeCodec.encode(serialize(value), protocolVersion);
        }

        /**
         * Decodes the given ByteBuffer to a value using the UDT codec.
         *
         * <p>This method decodes a ByteBuffer containing a serialized value into the corresponding Java
         * object. The bytes are first decoded by the underlying UDT codec into a {@link UdtValue} and then
         * converted to {@code T} via the subclass {@code deserialize(UdtValue)}.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * ByteBuffer bytes = codec.encode(new Address("123 Main St"), ProtocolVersion.V4);
         * Address address = codec.decode(bytes, ProtocolVersion.V4); // returns the reconstructed Address
         *
         * Address none = codec.decode(null, ProtocolVersion.V4);     // returns null for a null payload
         * }</pre>
         *
         * @param bytes the ByteBuffer containing the serialized value
         * @param protocolVersion the protocol version to use for decoding
         * @return the deserialized value, or {@code null} for a {@code null} payload
         * @throws IllegalArgumentException if the input cannot be decoded as this UDT or the non-null UDT cannot be mapped to the configured Java type
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public T decode(final ByteBuffer bytes, final ProtocolVersion protocolVersion) throws IllegalArgumentException, RuntimeException {
            return deserialize(udtValueTypeCodec.decode(bytes, protocolVersion));
        }

        /**
         * Parses a CQL UDT literal into a Java object of type {@code T}.
         *
         * <p>The driver UDT codec validates and decodes the literal first; the resulting
         * {@link UdtValue} is then mapped to the configured Java type. Empty or {@code NULL} input
         * returns {@code null}. The accepted representation is a CQL literal, not JSON.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * Address a = codec.parse("{street:'123 Main St'}"); // returns the parsed Address
         *
         * Address empty = codec.parse("");     // returns null (empty input)
         * Address nullS = codec.parse("NULL"); // returns null (the "NULL" sentinel)
         * Address nullV = codec.parse(null);   // returns null (null input)
         * }</pre>
         *
         * @param value the CQL UDT literal to parse
         * @return an instance of type {@code T}, or {@code null} if the input is empty or equal
         *         (case-insensitively) to {@link CassandraExecutorBase#NULL_STR}
         * @throws IllegalArgumentException if the input cannot be decoded as this UDT or the non-null UDT cannot be mapped to the configured Java type
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public T parse(final String value) throws IllegalArgumentException, RuntimeException {
            return Strings.isEmpty(value) || NULL_STR.equalsIgnoreCase(value) ? null : deserialize(udtValueTypeCodec.parse(value));
        }

        /**
         * Formats the given value as a CQL UDT literal.
         *
         * <p>The Java value is mapped to a {@link UdtValue}, then formatted by the driver's UDT
         * codec. If the value is null, this method returns {@link CassandraExecutorBase#NULL_STR}.
         * The returned representation is a CQL literal, not JSON. A driver {@link UdtValue}, which reaches this codec
         * when it is looked up by CQL type only ({@code CodecRegistry.codecFor(DataType)}), is formatted as is by the
         * driver's UDT codec.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * String literal = codec.format(new Address("123 Main St")); // e.g. {street:'123 Main St'}
         *
         * String nullStr = codec.format(null);                    // returns "NULL"
         * }</pre>
         *
         * @param value the value to format
         * @return a CQL UDT literal, or {@link CassandraExecutorBase#NULL_STR} if the value is null
         * @throws IllegalArgumentException if the non-null value cannot be mapped to this UDT, including an unsupported Java type,
         *         a collection with more elements than UDT fields, or text for a {@code blob} field that is not valid base64
         * @throws CodecNotFoundException if neither a registered codec nor a supported BLOB, TIME or TIMESTAMP conversion can map a non-null
         *         field value to its CQL type, or a field codec reports a missing codec while serializing
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public String format(final T value) throws IllegalArgumentException, CodecNotFoundException, RuntimeException {
            if (value == null) {
                return NULL_STR;
            }

            // The registry's codecFor(DataType) returns this registered codec for its user type, so code formatting a value read
            // from a row through that codec passes the raw UdtValue; mapping it as a T failed with ClassCastException (twin of the
            // driver 3 UDTValue.toString() failure). A driver value already has the UDT shape: the driver's UDT codec formats it.
            if (value instanceof final UdtValue udtValue) {
                return udtValueTypeCodec.format(udtValue);
            }

            return udtValueTypeCodec.format(serialize(value));
        }

        /**
         * Returns the Java type of this codec.
         *
         * <p>This method returns the generic type of the Java class associated with this codec.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * GenericType<Address> type = codec.getJavaType();      // GenericType wrapping Address.class
         * Class<?> raw = type.getRawType();                     // returns Address.class
         * }</pre>
         *
         * @return the Java type of this codec
         */
        @Override
        public GenericType<T> getJavaType() {
            return javaType;
        }

        /**
         * Returns the CQL type of this codec.
         *
         * <p>This method returns the Cassandra User Defined Type (UDT) associated with this codec.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressUserType, Address.class);
         *
         * DataType cqlType = codec.getCqlType(); // returns the UserDefinedType this codec was created against
         * }</pre>
         *
         * @return the CQL type of this codec
         */
        @Override
        public DataType getCqlType() {
            return cqlType;
        }

        /**
         * Creates an empty {@link UdtValue} for this codec's user-defined type, with every field
         * unset. Subclasses call this from {@link #serialize(Object)} to obtain the container they
         * populate.
         *
         * @return a new, empty {@code UdtValue} of this codec's CQL type
         * @throws NullPointerException if this codec was constructed with a null CQL type
         */
        protected UdtValue newUDTValue() throws NullPointerException {
            return cqlType.newValue();
        }

        /**
         * Converts a Java value into its Cassandra UDT representation. Implementations typically
         * start from {@link #newUDTValue()} and set one field per Java property.
         *
         * @param value the Java value to convert; implementations must accept {@code null}
         * @return the equivalent {@code UdtValue}, or {@code null} for a {@code null} input
         * @throws RuntimeException if the value cannot be mapped between the configured Java type and the UDT, a field codec rejects a value, or
         *         a bean accessor fails
         */
        protected abstract UdtValue serialize(T value) throws RuntimeException;

        /**
         * Converts a Cassandra UDT value back into its Java representation — the inverse of
         * {@link #serialize(Object)}.
         *
         * @param value the {@code UdtValue} read from Cassandra; implementations must accept
         *        {@code null}
         * @return the equivalent Java value, or {@code null} for a {@code null} input
         * @throws RuntimeException if the value cannot be mapped between the configured Java type and the UDT, a field codec rejects a value, or
         *         a bean accessor fails
         */
        protected abstract T deserialize(UdtValue value) throws RuntimeException;
    }

    /**
     * Default codec used by {@link CassandraExecutor#registerTypeCodec(Class)} for arbitrary Java
     * classes, mapping them to/from the Cassandra {@code TEXT} type by JSON serialization.
     *
     * <p>Values are serialized via {@link N#toJson(Object)} and deserialized via
     * {@link N#fromJson(String, Class)}. The driver-facing {@link #format(Object)} and
     * {@link #parse(String)} methods use the underlying text codec, so their values follow CQL
     * literal quoting and escaping rules. A {@code null} reference is represented by the unquoted
     * {@code NULL} literal in string form and by a {@code null} buffer in binary form.</p>
     *
     * @param <T> the Java class encoded/decoded by this codec
     */
    static class StringCodec<T> implements TypeCodec<T> {
        private static final TypeCodec<String> stringTypeCodec = TypeCodecs.TEXT;
        private final Class<T> javaClazz;
        private final GenericType<T> javaType;

        /**
         * Creates a {@code StringCodec} that JSON-marshals values of {@code javaClazz} to and from
         * Cassandra {@code TEXT}.
         *
         * @param javaClazz the Java class this codec encodes/decodes
         * @throws IllegalArgumentException if {@code javaClazz} is {@code null}
         */
        protected StringCodec(final Class<T> javaClazz) throws IllegalArgumentException {
            N.checkArgNotNull(javaClazz, cs.javaClazz);

            this.javaClazz = javaClazz;
            javaType = GenericType.of(javaClazz);
        }

        /**
         * Serializes the given value to a ByteBuffer using the String/TEXT codec.
         *
         * <p>This method is deprecated. Use {@link #encode(Object, ProtocolVersion)} instead.</p>
         *
         * @param value the value to serialize
         * @param protocolVersion the protocol version to use for serialization
         * @return a ByteBuffer containing the serialized value
         * @deprecated Use {@link #encode(Object, ProtocolVersion)} instead.
         * @throws ParsingException if JSON serialization rejects the value, including unsupported or cyclic content
         * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader
         * @throws IllegalArgumentException if the serialized JSON cannot be encoded as UTF-8 (for example, it contains
         *         an unpaired surrogate character)
         */
        @Deprecated
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion)
                throws ParsingException, UncheckedIOException, IllegalArgumentException {
            return stringTypeCodec.encode(serialize(value), protocolVersion);
        }

        /**
         * Deserializes the given ByteBuffer to a value using the String codec.
         *
         * <p>This method is deprecated. Use {@link #decode(ByteBuffer, ProtocolVersion)} instead.</p>
         *
         * @param bytes the ByteBuffer containing the serialized value
         * @param protocolVersion the protocol version to use for deserialization
         * @return the deserialized value
         * @deprecated Use {@link #decode(ByteBuffer, ProtocolVersion)} instead.
         * @throws IllegalArgumentException if {@code bytes} is not valid UTF-8
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        @Deprecated
        public T deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion)
                throws IllegalArgumentException, ParsingException, UncheckedIOException {
            return deserialize(stringTypeCodec.decode(bytes, protocolVersion));
        }

        /**
         * Encodes the given value to a ByteBuffer using the String codec.
         *
         * <p>This method encodes the value into a ByteBuffer suitable for storage in Cassandra TEXT columns.</p>
         *
         * @param value the value to encode
         * @param protocolVersion the protocol version to use for encoding
         * @return a ByteBuffer containing the encoded value
         * @throws ParsingException if JSON serialization rejects the value, including unsupported or cyclic content
         * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader
         * @throws IllegalArgumentException if the serialized JSON cannot be encoded as UTF-8 (for example, it contains
         *         an unpaired surrogate character)
         */
        @Override
        public ByteBuffer encode(final T value, final ProtocolVersion protocolVersion) throws ParsingException, UncheckedIOException, IllegalArgumentException {
            return stringTypeCodec.encode(serialize(value), protocolVersion);
        }

        /**
         * Decodes the given ByteBuffer to a value using the String codec.
         *
         * <p>This method decodes a ByteBuffer containing a serialized value into the corresponding Java object.</p>
         *
         * @param bytes the ByteBuffer containing the serialized value
         * @param protocolVersion the protocol version to use for decoding
         * @return the deserialized value
         * @throws IllegalArgumentException if {@code bytes} is not valid UTF-8
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        @Override
        public T decode(final ByteBuffer bytes, final ProtocolVersion protocolVersion) throws IllegalArgumentException, ParsingException, UncheckedIOException {
            return deserialize(stringTypeCodec.decode(bytes, protocolVersion));
        }

        /**
         * Parses a CQL {@code text} literal into a Java object of type {@code T}.
         *
         * <p>The underlying text codec first removes CQL quoting and unescapes the JSON payload.
         * An empty input or the unquoted {@link CassandraExecutorBase#NULL_STR NULL} literal is
         * decoded as {@code null}.</p>
         *
         * @param value the CQL text literal to parse
         * @return an instance of {@code T}, or {@code null} for empty/{@code NULL} input
         * @throws IllegalArgumentException if the nonempty, non-null-literal {@code value} is not a quoted CQL text literal
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        @Override
        public T parse(final String value) throws IllegalArgumentException, ParsingException, UncheckedIOException {
            return Strings.isEmpty(value) || NULL_STR.equals(value) ? null : deserialize(stringTypeCodec.parse(value));
        }

        /**
         * Formats the given value as a CQL {@code text} literal containing JSON.
         *
         * <p>The underlying text codec quotes and escapes the serialized JSON. A {@code null}
         * value is rendered as the unquoted {@link CassandraExecutorBase#NULL_STR NULL} literal.</p>
         *
         * @param value the value to format
         * @return a quoted CQL text literal, or {@link CassandraExecutorBase#NULL_STR NULL}
         *         if the value is {@code null}
         * @throws ParsingException if JSON serialization rejects the value, including unsupported or cyclic content
         * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader
         */
        @Override
        public String format(final T value) throws ParsingException, UncheckedIOException {
            return value == null ? NULL_STR : stringTypeCodec.format(serialize(value));
        }

        /**
         * Returns the Java type of this codec.
         *
         * <p>This method returns the generic type of the Java class associated with this codec.</p>
         *
         * @return the Java type of this codec
         */
        @Override
        public GenericType<T> getJavaType() {
            return javaType;
        }

        /**
         * Returns the CQL type of this codec.
         *
         * <p>This method returns the Cassandra TEXT type associated with this codec.</p>
         *
         * @return the CQL type of this codec
         */
        @Override
        public DataType getCqlType() {
            return DataTypes.TEXT;
        }

        /**
         * Converts a Java value to its JSON payload without applying CQL literal quoting.
         *
         * @param value the value to serialize
         * @return the JSON payload, or {@code null} for a {@code null} value
         * @throws ParsingException if JSON serialization rejects the value, including unsupported or cyclic content
         * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader
         */
        protected String serialize(final T value) throws ParsingException, UncheckedIOException {
            return value == null ? null : N.toJson(value);
        }

        /**
         * Converts a decoded JSON payload to the configured Java type.
         *
         * @param value the decoded JSON payload
         * @return the deserialized value, or {@code null} for a {@code null} payload
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        protected T deserialize(final String value) throws ParsingException, UncheckedIOException {
            return value == null ? null : N.fromJson(value, javaClazz);
        }
    }

    /**
     * Configuration settings applied to every CQL statement built by a {@link CassandraExecutor}.
     *
     * <p>Encapsulates the driver settings that are pushed onto each {@link Statement} via
     * {@code configStatement(...)}:</p>
     * <ul>
     *   <li>{@link ConsistencyLevel consistency} &mdash; replication-level read/write consistency
     *       (for example {@link ConsistencyLevel#QUORUM QUORUM},
     *       {@link ConsistencyLevel#LOCAL_QUORUM LOCAL_QUORUM}).</li>
     *   <li>{@code serialConsistency} &mdash; serial consistency for lightweight transactions
     *       ({@code IF EXISTS} / {@code IF NOT EXISTS}); typically
     *       {@link ConsistencyLevel#SERIAL SERIAL} or {@link ConsistencyLevel#LOCAL_SERIAL
     *       LOCAL_SERIAL}.</li>
     *   <li>{@code fetchSize} &mdash; driver page size (rows per fetched page) when streaming
     *       results.</li>
     *   <li>{@code timeout} &mdash; per-statement timeout.</li>
     *   <li>{@code traceQuery} &mdash; enables server-side query tracing.</li>
     * </ul>
     *
     * <p>Any {@code null} field is left at the driver's default and not applied to the statement.
     * This class uses Lombok annotations ({@code @Builder}, {@code @Data},
     * {@code @Accessors(fluent = true)}) to provide a fluent builder and fluent accessors; the
     * default and all-arguments constructors are declared below.</p>
     */
    @Builder
    @Data
    @Accessors(fluent = true)
    public static final class StatementSettings {

        private ConsistencyLevel consistency;
        private ConsistencyLevel serialConsistency;
        private Integer fetchSize;
        private Duration timeout;
        private Boolean traceQuery;

        /**
         * Creates an empty {@code StatementSettings} with every field {@code null} (i.e. no driver
         * defaults overridden). Fields can be populated via the fluent setters.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * StatementSettings settings = new StatementSettings(); // every field is null (driver defaults)
         * settings.consistency(ConsistencyLevel.QUORUM)         // fluent setters return the same instance
         *         .fetchSize(1000);
         * CassandraExecutor executor = new CassandraExecutor(session, settings);
         * }</pre>
         *
         */
        public StatementSettings() {
        }

        /**
         * Creates a {@code StatementSettings} with all fields populated. {@code null} fields are
         * treated as "do not override the driver default."
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * StatementSettings settings = new StatementSettings(
         *     ConsistencyLevel.QUORUM, ConsistencyLevel.SERIAL, 1000, Duration.ofSeconds(30), Boolean.TRUE);
         * // settings.consistency() == QUORUM, settings.fetchSize() == 1000, settings.traceQuery() == true
         *
         * // Leave individual settings at the driver default by passing null:
         * StatementSettings minimal = new StatementSettings(
         *     ConsistencyLevel.QUORUM, null, null, null, null); // only consistency overridden
         * }</pre>
         *
         * @param consistency replication-level consistency, or {@code null} for the driver default
         * @param serialConsistency serial consistency for LWT operations, or {@code null} for the
         *        driver default
         * @param fetchSize driver page size, or {@code null} for the driver default
         * @param timeout per-statement timeout, or {@code null} for the driver default; driver 4.19 (through 4.19.4) ignores it for batch statements
         * @param traceQuery {@code true} to enable server-side query tracing, {@code false} to
         *        disable, or {@code null} to leave unset
         */
        public StatementSettings(final ConsistencyLevel consistency, final ConsistencyLevel serialConsistency, final Integer fetchSize, final Duration timeout,
                final Boolean traceQuery) {
            this.consistency = consistency;
            this.serialConsistency = serialConsistency;
            this.fetchSize = fetchSize;
            this.timeout = timeout;
            this.traceQuery = traceQuery;
        }

    }
}
