/*
 * Copyright (C) 2015 HaiYang Li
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

package com.landawn.abacus.da.cassandra.v3;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiFunction;
import java.util.function.IntFunction;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.Duration;
import com.datastax.driver.core.LocalDate;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ProtocolVersion;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.TupleType;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.TypeCodec;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.exceptions.CodecNotFoundException;
import com.datastax.driver.core.exceptions.InvalidTypeException;
import com.datastax.driver.core.exceptions.NoHostAvailableException;
import com.datastax.driver.core.policies.RetryPolicy;
import com.datastax.driver.mapping.Mapper;
import com.datastax.driver.mapping.MappingManager;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.da.cassandra.CassandraExecutorBase;
import com.landawn.abacus.da.cassandra.CqlBuilder;
import com.landawn.abacus.da.cassandra.CqlMapper;
import com.landawn.abacus.da.cassandra.ParsedCql;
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
import com.landawn.abacus.util.MutableByte;
import com.landawn.abacus.util.MutableInt;
import com.landawn.abacus.util.MutableLong;
import com.landawn.abacus.util.MutableShort;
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
 * Legacy Cassandra database executor for Cassandra Java Driver 3.x compatibility.
 *
 * <p><strong>IMPORTANT:</strong> This is a legacy implementation designed for compatibility
 * with Cassandra Java Driver 3.x. For new applications, use the modern
 * {@link com.landawn.abacus.da.cassandra.CassandraExecutor} which supports
 * the latest Cassandra Java Driver 4.x with improved performance, better async support,
 * and enhanced features.</p>
 *
 * <p>This executor provides comprehensive database operations for Cassandra using the
 * DataStax Java Driver 3.x API. It offers the same rich feature set as the modern
 * executor but uses the older driver architecture and API interfaces.</p>
 *
 * <h2>Key Features</h2>
 * <ul>
 * <li><strong>Driver 3.x Support:</strong> Compatible with com.datastax.driver.core.* packages</li>
 * <li><strong>Multiple Parameter Binding:</strong>
 *     <ul>
 *     <li>Positional parameters: {@code SELECT * FROM users WHERE id = ?}</li>
 *     <li>Named parameters: {@code SELECT * FROM users WHERE id = :userId}</li>
 *     <li>Entity parameter binding using reflection</li>
 *     <li>Map-based parameter binding</li>
 *     </ul>
 * </li>
 * <li><strong>Comprehensive Result Mapping:</strong>
 *     <ul>
 *     <li>Automatic POJO mapping with configurable naming policies</li>
 *     <li>Collection and Map result types</li>
 *     <li>Primitive value extraction</li>
 *     <li>Custom row mappers and type codecs</li>
 *     </ul>
 * </li>
 * <li><strong>Cassandra-Specific Features:</strong>
 *     <ul>
 *     <li>Prepared statement caching and pooling</li>
 *     <li>Batch operations with different batch types</li>
 *     <li>TTL and timestamp support</li>
 *     <li>Conditional operations (IF EXISTS, IF NOT EXISTS)</li>
 *     <li>Async operations exposed through {@link com.landawn.abacus.util.ContinuableFuture}
 *         (the underlying driver 3.x produces Guava {@code ListenableFuture})</li>
 *     </ul>
 * </li>
 * <li><strong>Performance Optimizations:</strong>
 *     <ul>
 *     <li>PreparedStatement caching (keyed by resolved CQL text up to {@code POOLABLE_LENGTH}); a fresh BoundStatement per call</li>
 *     <li>Type codec registration and caching</li>
 *     <li>Connection reuse through session management</li>
 *     <li>Configurable consistency levels and retry policies</li>
 *     </ul>
 * </li>
 * </ul>
 *
 * <h3>Boolean Conversion</h3>
 * <p>Column reads into {@code Boolean}/{@code boolean} targets and bind values for {@code boolean} columns follow the strict
 * rule described under <i>Boolean Conversion</i> in {@link CassandraExecutorBase}: only an {@code int}, {@code smallint} or
 * {@code tinyint} value {@code 1} (true), {@code 0} or {@code -1} (both false), and the text {@code 1}, {@code 0}, {@code -1},
 * {@code y}, {@code Y}, {@code n}, {@code N}, {@code true} or {@code false} (any case) convert. Text is read without its
 * leading and trailing padding ({@code " Y "} converts), and empty or whitespace-only text converts to {@code false} for a
 * {@code boolean} and a {@code Boolean} target alike. Any other value read, including
 * every {@code bigint}, {@code double} or {@code decimal} value and a {@code count(*)} result, throws
 * {@link IllegalArgumentException}; a bind value the rule rejects (a {@code Long 1L}, the text {@code "yes"}) is bound
 * unchanged and fails with the driver's {@code CodecNotFoundException}.</p>
 *
 * <h3>Date, Timestamp, Inet and Blob Conversion</h3>
 * <p>A {@code date} column (driver type {@link LocalDate}) read into a {@code java.time.LocalDateTime} target or bean property
 * (including a UDT field read into a bean property) is the start of that day, and one read into an {@code Instant},
 * {@code ZonedDateTime} or {@code OffsetDateTime} is the start of that day in the JVM default time zone (the instant a
 * {@link Date} target of the same column receives). The day is taken from the driver value's day count, not its text (which has
 * no four-digit year outside 1000-9999), so a {@code date} column read into a {@code java.time.LocalDate} is that day whatever its
 * year, and one read into a {@code Date}, {@code java.sql.Date}, {@code Timestamp} or {@code Calendar} is the start of that day
 * in the JVM default time zone for the years 1 to 9999 (as the 4.x executor converts a date). A {@code timestamp} column (driver
 * type {@link Date}) read into an {@code OffsetTime} is that instant's time of day in the JVM default time zone, as for a
 * {@code LocalTime} target, and one read into a text target or property (a {@code String}, {@code CharSequence},
 * {@code StringBuilder} or {@code StringBuffer}, alone, in an {@code Optional}-like wrapper, as an element of a collection of text
 * or as a text value of a UDT's field map) is the instant's ISO-8601 text with its milliseconds, for example
 * {@code 2020-01-02T03:04:05.678Z} ({@code 2020-01-02T03:04:05Z} for a whole second), as the 4.x executor reads it; binding that
 * text to a {@code timestamp} column stores the same instant. (A {@code Date} bound to a {@code text} column is stored to the
 * second, {@code 2020-01-02T03:04:05Z}, as before.) A {@code time} column (driver type {@code Long}, nanoseconds since
 * midnight) read into a text target is the time's ISO text, for example {@code 01:02:03.123456789}, as the 4.x executor reads
 * it, and so is each time of a {@code list}, {@code set} or {@code map} column read into text; a numeric or untyped target
 * receives the nanosecond count. A {@code list}, {@code set} or {@code map} column read into a text target ({@code String},
 * {@code CharSequence}, {@code StringBuilder}, {@code StringBuffer}, alone or in an {@code Optional}-like wrapper; not a
 * {@code Comparable} or {@code Object}) is the text of the collection of each element's text, as a {@code List<String>} (or
 * {@code Map<String, String>}) target of the same column holds it: a blob's base64 text, an {@code inet}'s address text, a
 * {@code timestamp}'s ISO-8601 text ({@code ["2020-01-02T03:04:05.678Z"]}), the text of a {@code date}, {@code time},
 * {@code duration} or {@code uuid}; numbers and booleans are written as such ({@code [1, 2]}), and one holding UDT or tuple
 * values is its CQL literal (see <i>UDT and Tuple Values</i>), as the 4.x executor reads it. A {@code map} (a column, a UDT field
 * or an element) read into a collection or array of text ({@code List<String>}, {@code Set<String>}, {@code String[]}, also in an
 * {@code Optional}-like wrapper or as the value type of a UDT's field map) is that container of one element, the map's text as a
 * {@code String} target of it holds it (a {@code map<text, time>} as one element of the form {@code {"k": "07:08:09"}}). A
 * Cassandra 5 {@code vector} column is a custom type to driver 3, decoded as the {@code ByteBuffer} of its bytes: it is read by
 * the {@code blob} rules below. An
 * {@code inet} column read into a {@code String} is the address text (for example {@code "127.0.0.1"}, not the
 * {@code "/127.0.0.1"} of {@code InetAddress.toString()}), as is an {@link InetAddress} bound to a {@code text} column; so is one
 * read into any other text target: a type a {@code String} is an instance of and the address is not ({@code CharSequence},
 * {@code Comparable}), and a {@code StringBuilder} or {@code StringBuffer}, which receives that text as such (a
 * {@code Serializable} or {@code Object} target holds the {@code InetAddress} itself).
 * A {@code blob} column (driver type {@link ByteBuffer}) read into a {@code String} target or bean property (including a nested
 * dotted column and a UDT field read into a bean property) is the base64 text of the buffer's remaining bytes; the driver's
 * buffer is not consumed. A {@code String} (or a {@code StringBuilder} or {@code StringBuffer}) bound to a {@code blob} column
 * (or to a custom-type column, which the driver also binds
 * from a {@link ByteBuffer}, or written to a {@code blob} UDT field) is base64 text, decoded into the blob's bytes; text that is
 * not valid base64 is rejected with an {@link IllegalArgumentException}. Any other value for such a column or field, except a
 * {@code ByteBuffer}, a {@code byte[]} (written as its bytes) or a value a registered codec accepts, is not converted, so the
 * driver rejects it with a {@code CodecNotFoundException}; the exceptions are a value wrapper (see below) and a value of an
 * application class (not a JDK or abacus class) bound to a column, which is converted as {@code N.convert} converts it, so a
 * converter registered for its class ({@code N.registerConverter}) applies, and which is bound unchanged (rejected by the driver)
 * when that conversion yields a buffer with bytes before its position and none after it, which has no content to bind:
 * {@code N.convert}'s base64 reading of the value's text when no converter is registered (a driver {@code Duration} or a Guava
 * {@code UnsignedLong}, for example); a converter's empty buffer (position 0) is bound as an empty blob. An empty
 * {@code Optional}-like value (an empty {@code Optional} or {@code OptionalInt}, a {@code Nullable} or {@code Holder} of
 * {@code null}, ...) bound to a {@code blob} (or custom-type) column binds {@code NULL}, as for an {@code int} or {@code text}
 * column. A present one, bound to any column, binds as its content would: content that the column's codec or a registered codec
 * (a {@code TypeCodec} for its class) accepts is bound as is, and other content is converted by these rules (for a {@code blob}
 * column a {@code ByteBuffer}, a {@code byte[]}, base64 text or an application value its converter turns into a buffer); content
 * that has no form for the column is bound unchanged in its wrapper and rejected by the driver.
 * {@code byte[]} and {@code ByteBuffer} targets receive the blob's bytes, and a {@code ByteBuffer} bound to a {@code text} column
 * is the base64 text of its remaining bytes, which a {@code text} column read into a {@code ByteBuffer} target or property (alone,
 * in an {@code Optional}-like wrapper or as an element of a collection or array) decodes into a buffer of those bytes, positioned
 * at 0. A {@code blob} read into a target or bean property that a {@code String} is an
 * instance of and the buffer is not ({@code CharSequence}, {@code Serializable}, ...) receives the base64 text, and one read into
 * a {@code StringBuilder} or {@code StringBuffer} receives that text as such; a target the buffer already is ({@code Object},
 * {@code Comparable}) holds the buffer itself. A {@code blob} read into a {@code java.util.Optional}, an abacus {@code Optional} or
 * {@code Nullable}, or a {@code Holder} (top-level, dotted, a UDT field or a collection element alike) is that wrapper of the blob
 * converted to its declared element type by these rules, so a wrapper bound to a {@code blob} column reads back
 * ({@code Optional<ByteBuffer>}: the buffer, {@code Nullable<byte[]>}: its bytes, {@code Optional<String>}: its base64 text;
 * {@code Optional<Long>} is rejected); a target that declares no element type (a single-value {@code Optional.class}) holds the
 * buffer, and a {@code NULL} column is an empty wrapper (in an entity or single value; an {@code extractData} {@code Dataset}
 * keeps {@code null}). A {@code blob} has no other form: one read into a target or bean property
 * of another type (a number or other primitive, a date/time type, {@code UUID}, {@code Map}, a primitive {@code Optional} such as
 * {@code OptionalInt}, a {@code CharSequence} class abacus does not build from text such as {@code CharBuffer}, or an array whose
 * element type is not {@code byte}, {@code ByteBuffer} or a supertype of it) is rejected with an {@link IllegalArgumentException}
 * (a collection target or bean property, top-level, dotted or a UDT
 * field alike, holds the blob as its only element converted to the element type: a {@code List<byte[]>} its bytes, a
 * {@code List<String>} or {@code Set<String>} its base64 text, a {@code List<ByteBuffer>} or {@code List<Object>} the buffer, and a
 * {@code List<Long>} is rejected), and a {@code ByteBuffer} bound to a column of such a type is bound unchanged, which the driver
 * rejects with a {@code CodecNotFoundException}. A target whose abacus {@code Type} is a class of the application's own
 * (registered with {@code TypeFactory.registerType(Class, Type)}) is converted by that {@code Type}, as {@code N.convert} converts
 * it; a {@code Type} that {@code TypeFactory.registerType} builds from to/from-string functions converts a value from its text only
 * and is rejected like a built-in one.</p>
 *
 * <h3>UDT and Tuple Values</h3>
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
 * (case-sensitively), entries naming no field are ignored, and a {@code Map} naming no field at all (an empty one, a
 * misspelled or differently cased name) is never written as a UDT of {@code null} fields: bound to the column (or as an
 * element, key or value of its collection) it is bound unchanged and rejected by the driver, and given for a nested UDT at any
 * depth (a UDT field of such a {@code Map}, or a UDT element, key or value of a collection field), as for the value or a nested
 * UDT of a {@code UDTCodec<Map>}, it fails with a {@code CodecNotFoundException} whose message names the field by its path
 * ({@code inn.street}). A UDT read into a {@code Map} names every field ({@code null} ones too, a {@code null} nested UDT as
 * {@code null}), so it is written back unchanged. To write a UDT whose fields are all {@code null}, bind a {@code Map} with a
 * field mapped to {@code null}, or a {@link UDTValue}. See {@link #prepareStatement(String, Object...)} for a single
 * {@code Map} parameter.</p>
 *
 * <h3>Number Conversion</h3>
 * <p>A bind value converted to its column's type must keep its number: a number with a fractional part (for example a
 * {@code Double}, {@code Float} or {@code BigDecimal} {@code 1.5}, or an abacus {@code Fraction} {@code 3/2}) bound to an integer
 * column ({@code tinyint}, {@code smallint}, {@code int}, {@code bigint}, {@code varint} or {@code counter}, and a {@code time}
 * column, which a number binds as nanoseconds since midnight), and a finite number beyond the range of a {@code float} or
 * {@code double} column (for example {@code 1e300} for a {@code float}), are rejected with an {@link IllegalArgumentException}
 * naming the parameter, the value and the column's CQL type, instead of being bound truncated or as {@code Infinity}. So is a
 * number bound to a {@code timestamp} column (epoch milliseconds) that is not a whole number within the {@code long} range (a
 * fractional, {@code NaN}, infinite or overflowing one, for example {@code 1.5}), which a {@code timestamp} UDT field rejects too
 * (with the driver's {@code CodecNotFoundException}); {@code Long.MIN_VALUE} and {@code Long.MAX_VALUE} bind. An exact
 * conversion is bound ({@code 2.0} to an {@code int} column binds {@code 2}), as is a number rounded to the nearest
 * {@code float} or {@code double} ({@code 0.1} to a {@code float} column binds {@code 0.1f}), and a value out of the integer
 * column's range, or a {@code NaN} or infinite value for it or for a {@code decimal} column, fails with
 * {@link ArithmeticException}. This check applies to
 * binding only: a column value read into a narrower target (a {@code double} column into an {@code int} property) is converted
 * as {@code N.convert} converts it.</p>
 *
 * <h3>Row Conversion with {@code N.convert}</h3>
 * <p>Loading this class registers a converter with abacus-common for driver rows, so {@code N.convert(row, targetClass)} maps a
 * {@link Row} as {@link #toList(ResultSet, Class)} maps each row: to a bean, a {@code Map}, a collection, an object array, or (for
 * a one-column row) a single value. abacus-common looks converters up by class and superclass but not by interface, so the
 * converter is registered for {@code Row.class} and for the driver's row implementation class
 * ({@code com.datastax.driver.core.ArrayBackedRow}). A target the row already is an instance of (such as {@code Row} or
 * {@code Object}) returns the row itself.</p>
 *
 * <h3>Migration Path</h3>
 * <p>Applications using this legacy executor should consider migrating to the modern
 * {@link com.landawn.abacus.da.cassandra.CassandraExecutor} for:</p>
 * <ul>
 * <li>Better performance and reduced memory usage</li>
 * <li>Improved async programming model (built on the 4.x driver's native {@code CompletionStage} API
 *     rather than Guava {@code ListenableFuture}; both executors expose {@code ContinuableFuture})</li>
 * <li>Enhanced query builder integration</li>
 * <li>Active development and bug fixes</li>
 * <li>Support for newer Cassandra features</li>
 * </ul>
 *
 * <h3>Basic Usage Examples</h3>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * // Initialize with Cluster and Session (Driver 3.x)
 * Cluster cluster = Cluster.builder()
 *     .addContactPoint("127.0.0.1")
 *     .build();
 * Session session = cluster.connect("mykeyspace");
 *
 * // Create executor with custom settings
 * StatementSettings settings = StatementSettings.builder()
 *     .consistency(ConsistencyLevel.QUORUM)
 *     .fetchSize(1000)
 *     .readTimeoutMillis(30000)
 *     .build();
 *
 * CassandraExecutor executor = new CassandraExecutor(session, settings);
 *
 * // Basic operations
 * List<User> users = executor.list(User.class, "SELECT * FROM users WHERE status = ?", "active");
 *
 * // Entity operations
 * User user = new User("john", "john@example.com", "active");
 * executor.insert(user);
 *
 * // Async operations (returned by AsyncCassandraExecutor)
 * ContinuableFuture<List<User>> futureUsers = executor.async().list(User.class,
 *     "SELECT * FROM users WHERE created_at > ?", yesterday);
 * }</pre>
 *
 * <h3>Advanced Features</h3>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * // Custom type codec registration
 * executor.registerTypeCodec(CustomAddress.class);
 *
 * // Batch operations
 * List<User> users = Arrays.asList(user1, user2, user3);
 * executor.batchInsert(users, BatchStatement.Type.LOGGED);
 *
 * // UDT (User Defined Type) support
 * UserType addressType = cluster.getMetadata()
 *     .getKeyspace("mykeyspace")
 *     .getUserType("address");
 *
 * UDTCodec<Address> addressCodec = UDTCodec.create(addressType, Address.class);
 * cluster.getConfiguration().getCodecRegistry().register(addressCodec);
 * // The entity property holding the UDT (User.address) must be annotated with @Column: a bean-typed property without it is
 * // a sub-entity, which generated INSERT/UPDATE/select-all statements leave out (see CassandraExecutorBase).
 *
 * // Custom row mapping
 * List<String> userNames = executor.list(String.class,
 *     "SELECT name FROM users WHERE department = ?", "engineering");
 * }</pre>
 *
 * <h3>Thread Safety</h3>
 * <p>This class is thread-safe and designed for concurrent use. The underlying Cassandra
 * session and prepared statement pools are managed safely across multiple threads.
 * However, applications should properly manage the session and cluster lifecycle.</p>
 *
 * <h3>Resource Management</h3>
 * <p>Always properly close resources to avoid connection leaks. The executor's
 * {@link #close()} closes the underlying {@link com.datastax.driver.core.Session},
 * the associated {@link com.datastax.driver.core.Cluster}, and the internal statement
 * caches:</p>
 * <pre>{@code
 * CassandraExecutor executor = new CassandraExecutor(session);
 * try {
 *     // Perform database operations
 * } finally {
 *     executor.close();   // releases session + cluster + caches
 * }
 * }</pre>
 *
 * <p><b>Naming convention:</b> this executor uses the abacus "house" CRUD vocabulary shared by the
 * {@code Condition}/{@code SqlBuilder}-based executors (Cassandra, BigQuery): {@code get}/{@code gett},
 * {@code findFirst}, {@code list}, {@code query} (returns a {@code Dataset}), {@code stream},
 * {@code exists}, {@code count}, and {@code insert}/{@code update}/{@code delete} (plus the
 * {@code batchInsert}/{@code batchUpdate}/{@code batchDelete} helpers). Driver-native method names are
 * intentionally not exposed; contrast the driver-passthrough executors (HBase, DynamoDB, Cosmos, Neo4j),
 * which keep their underlying driver's vocabulary.</p>
 *
 * @deprecated Use {@link com.landawn.abacus.da.cassandra.CassandraExecutor}
 *             for new applications (requires Cassandra Java Driver 4.x).
 * @see com.landawn.abacus.da.cassandra.CassandraExecutor
 * @see CqlBuilder
 * @see CqlMapper
 * @see com.datastax.driver.core.Cluster
 * @see com.datastax.driver.core.Session
 * @see com.landawn.abacus.query.Filters
 */
@Deprecated
public final class CassandraExecutor extends CassandraExecutorBase<Row, ResultSet, Statement, PreparedStatement, BatchStatement.Type> {

    static {
        final BiFunction<Row, Class<?>, Object> converter = CassandraExecutor::readRow;

        N.registerConverter(Row.class, converter);
        // WHY: abacus-common looks a converter up by the value's exact class and then its superclasses, never its interfaces,
        // so the Row.class registration alone never fires: every row driver 3 returns is an ArrayBackedRow, and N.convert(row,
        // Bean.class) or N.convert(row, Map.class) threw ParsingException while N.convert(row, Object[].class) gave [row].
        // Registering the driver's concrete (package-private) row class too makes N.convert map a row as toList/findFirst do.
        registerRowConverter("com.datastax.driver.core.ArrayBackedRow", converter);
    }

    /**
     * Registers {@code converter} for the driver's row class {@code className}. The class is package-private in the driver, so
     * it is resolved by name; a driver version without it (or without it as a {@link Row}) is skipped, keeping only the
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

    /**
     * Maximum CQL text length, in characters, that is eligible for the {@code PreparedStatement}
     * cache. Longer statements are prepared on every call rather than retained, which bounds the
     * cache's memory footprint.
     */
    static final int POOLABLE_LENGTH = 1024;

    private static final Logger logger = LoggerFactory.getLogger(CassandraExecutor.class);

    private static final Map<String, Class<?>> namedDataType = new HashMap<>();

    static {
        namedDataType.put(DataType.Name.BOOLEAN.name(), Boolean.class);
        namedDataType.put(DataType.Name.TINYINT.name(), Byte.class);
        namedDataType.put(DataType.Name.SMALLINT.name(), Short.class);
        namedDataType.put(DataType.Name.INT.name(), Integer.class);
        namedDataType.put(DataType.Name.COUNTER.name(), Long.class);
        namedDataType.put(DataType.Name.BIGINT.name(), Long.class);
        namedDataType.put(DataType.Name.FLOAT.name(), Float.class);
        namedDataType.put(DataType.Name.DOUBLE.name(), Double.class);
        namedDataType.put(DataType.Name.VARINT.name(), BigInteger.class);
        namedDataType.put(DataType.Name.DECIMAL.name(), BigDecimal.class);

        namedDataType.put(DataType.Name.TIME.name(), Long.class);
        namedDataType.put(DataType.Name.DATE.name(), LocalDate.class);
        namedDataType.put(DataType.Name.TIMESTAMP.name(), Date.class);

        namedDataType.put(DataType.Name.ASCII.name(), String.class);
        namedDataType.put(DataType.Name.TEXT.name(), String.class);
        namedDataType.put(DataType.Name.VARCHAR.name(), String.class);

        namedDataType.put(DataType.Name.INET.name(), InetAddress.class);
        namedDataType.put(DataType.Name.UUID.name(), UUID.class);
        namedDataType.put(DataType.Name.TIMEUUID.name(), UUID.class);
        namedDataType.put(DataType.Name.LIST.name(), List.class);
        namedDataType.put(DataType.Name.SET.name(), Set.class);
        namedDataType.put(DataType.Name.MAP.name(), Map.class);
        namedDataType.put(DataType.Name.TUPLE.name(), TupleValue.class);
        namedDataType.put(DataType.Name.DURATION.name(), Duration.class);
        namedDataType.put(DataType.Name.UDT.name(), UDTValue.class);
        namedDataType.put(DataType.Name.BLOB.name(), ByteBuffer.class);
        namedDataType.put(DataType.Name.CUSTOM.name(), ByteBuffer.class);
    }

    private final KeyedObjectPool<String, PoolableAdapter<PreparedStatement>> preparedStatementPool;

    private final Cluster cluster;

    private final Session session;

    private final CodecRegistry codecRegistry;

    private final MappingManager mappingManager;

    private final StatementSettings settings;

    private final AsyncCassandraExecutor asyncCassandraExecutor;

    /**
     * Creates a new CassandraExecutor with the specified Cassandra session (Driver 3.x).
     *
     * <p>This constructor initializes the executor with default settings and no CQL mapper.
     * The session should be obtained from a properly configured Cluster instance with
     * appropriate contact points and keyspace settings.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Cluster cluster = Cluster.builder().addContactPoint("127.0.0.1").build();
     * Session session = cluster.connect("mykeyspace");
     * CassandraExecutor executor = new CassandraExecutor(session); // ready to use; null session throws IllegalArgumentException
     * }</pre>
     *
     * @param session the Cassandra session from Driver 3.x (com.datastax.driver.core.Session)
     * @throws IllegalArgumentException if {@code session} is {@code null}
     * @throws RuntimeException if the session's cluster was closed or failed to initialize (an
     *         {@link IllegalStateException}), or the driver cannot initialize a not-yet-initialized {@code session}
     *         (for example, a {@link NoHostAvailableException} when no host can be reached)
     */
    public CassandraExecutor(final Session session) throws IllegalArgumentException, RuntimeException {
        this(session, null);
    }

    /**
     * Creates a new CassandraExecutor with specified session and statement settings.
     *
     * <p>The statement settings configure the default behavior applied to every statement
     * built by this executor; a {@code null} value leaves the driver defaults in place.
     * The settings are applied to all operations unless overridden on a per-operation basis.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * StatementSettings settings = StatementSettings.builder()
     *     .consistency(ConsistencyLevel.QUORUM)
     *     .fetchSize(1000)
     *     .build();
     * CassandraExecutor executor = new CassandraExecutor(session, settings); // settings may be null (driver defaults are used)
     * }</pre>
     *
     * @param session the Cassandra session from Driver 3.x
     * @param settings default statement configuration, or null for driver defaults
     * @throws IllegalArgumentException if {@code session} is {@code null}
     * @throws RuntimeException if the session's cluster was closed or failed to initialize (an
     *         {@link IllegalStateException}), or the driver cannot initialize a not-yet-initialized {@code session}
     *         (for example, a {@link NoHostAvailableException} when no host can be reached)
     */
    public CassandraExecutor(final Session session, final StatementSettings settings) throws IllegalArgumentException, RuntimeException {
        this(session, settings, null);
    }

    /**
     * Creates a new CassandraExecutor with session, settings, and CQL mapper.
     *
     * <p>This constructor enables use of pre-configured CQL statements stored in external
     * configuration files through the CQL mapper, while also allowing custom statement
     * execution settings. This is useful for applications that externalize complex queries.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CqlMapper cqlMapper = CqlMapper.loadFrom("queries.xml");
     * CassandraExecutor executor = new CassandraExecutor(session, settings, cqlMapper);
     * // Pass the mapper KEY (id) as the query; the executor resolves it via the CqlMapper:
     * ResultSet rs = executor.execute("findUserById", userId); // "findUserById" is looked up in cqlMapper
     * }</pre>
     *
     * @param session the Cassandra session from Driver 3.x
     * @param settings default statement configuration, or null for driver defaults
     * @param cqlMapper mapper containing pre-configured CQL statements, or null if not needed
     * @throws IllegalArgumentException if {@code session} is {@code null}
     * @throws RuntimeException if the session's cluster was closed or failed to initialize (an
     *         {@link IllegalStateException}), or the driver cannot initialize a not-yet-initialized {@code session}
     *         (for example, a {@link NoHostAvailableException} when no host can be reached)
     * @see CqlMapper
     */
    public CassandraExecutor(final Session session, final StatementSettings settings, final CqlMapper cqlMapper)
            throws IllegalArgumentException, RuntimeException {
        this(session, settings, cqlMapper, null);
    }

    /**
     * Creates a new CassandraExecutor with full configuration options for Driver 3.x.
     *
     * <p>This constructor provides complete control over executor behavior, including
     * statement execution settings, pre-configured CQL mappings, and property name
     * mapping policies for entity operations.</p>
     *
     * <h4>StatementSettings Configuration:</h4>
     * <ul>
     * <li><strong>consistency:</strong> Default consistency level (ONE, QUORUM, ALL, etc.)</li>
     * <li><strong>serialConsistency:</strong> Serial consistency for conditional operations</li>
     * <li><strong>retryPolicy:</strong> Retry behavior for failed operations</li>
     * <li><strong>fetchSize:</strong> Number of rows to fetch per page</li>
     * <li><strong>readTimeoutMillis:</strong> Per-host read timeout in milliseconds, not a whole-query timeout
     *     (driver 3 {@code Statement.setReadTimeoutMillis}; {@code 0} disables it, and a negative value makes building each
     *     statement fail with {@link IllegalArgumentException})</li>
     * <li><strong>traceQuery:</strong> Enable query tracing for debugging</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * StatementSettings settings = StatementSettings.builder()
     *     .consistency(ConsistencyLevel.QUORUM)
     *     .serialConsistency(ConsistencyLevel.SERIAL)
     *     .fetchSize(1000)
     *     .readTimeoutMillis(30000)
     *     .traceQuery(false)
     *     .build();
     *
     * CassandraExecutor executor = new CassandraExecutor(
     *     session, settings, cqlMapper, NamingPolicy.SNAKE_CASE); // null namingPolicy defaults to SNAKE_CASE
     * }</pre>
     *
     * @param session the Cassandra session from Driver 3.x
     * @param settings default statement configuration, or null for driver defaults
     * @param cqlMapper mapper containing pre-configured CQL statements, or null
     * @param namingPolicy policy for mapping Java property names to Cassandra column names,
     *                     or null for SNAKE_CASE
     * @throws IllegalArgumentException if {@code namingPolicy} is not {@code SNAKE_CASE},
     *         {@code SCREAMING_SNAKE_CASE} or {@code CAMEL_CASE} (checked before {@code session}), or
     *         {@code session} is {@code null}
     * @throws RuntimeException if the session's cluster was closed or failed to initialize (an
     *         {@link IllegalStateException}), or the driver cannot initialize a not-yet-initialized {@code session}
     *         (for example, a {@link NoHostAvailableException} when no host can be reached)
     * @see StatementSettings
     * @see NamingPolicy
     */
    public CassandraExecutor(final Session session, final StatementSettings settings, final CqlMapper cqlMapper, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, RuntimeException {
        super(cqlMapper, namingPolicy);
        this.session = N.checkArgNotNull(session, cs.session);
        cluster = this.session.getCluster();
        codecRegistry = cluster.getConfiguration().getCodecRegistry();
        mappingManager = new MappingManager(this.session);

        if (settings == null) {
            this.settings = null;
        } else {
            this.settings = new StatementSettings().consistency(settings.consistency())
                    .serialConsistency(settings.serialConsistency())
                    .retryPolicy(settings.retryPolicy())
                    .fetchSize(settings.fetchSize())
                    .readTimeoutMillis(settings.readTimeoutMillis())
                    .traceQuery(settings.traceQuery());
        }

        asyncCassandraExecutor = new AsyncCassandraExecutor(this);

        // The pool registers eviction and shutdown tasks. Allocate it last so failed session/mapper initialization
        // cannot leave an unreachable pool whose tasks keep it alive.
        preparedStatementPool = PoolFactory.createKeyedObjectPool(1024, 3000);
    }

    /**
     * Returns the underlying Cassandra cluster instance from Driver 3.x.
     *
     * <p>This provides access to the cluster configuration, metadata, and connection
     * pooling settings. Use with caution as direct cluster manipulation can affect
     * the executor's behavior and connection management.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Cluster cluster = executor.cluster();       // returns the same Cluster used to build this executor
     * // Access metadata
     * Metadata metadata = cluster.getMetadata();
     * // Get keyspace information
     * KeyspaceMetadata keyspace = metadata.getKeyspace("mykeyspace");
     * }</pre>
     *
     * @return the Cassandra cluster instance from Driver 3.x
     */
    public Cluster cluster() {
        return cluster;
    }

    /**
     * Returns the underlying Cassandra session from Driver 3.x.
     *
     * <p>This provides direct access to the session for operations not covered by
     * the executor API. Use with caution as direct session manipulation bypasses
     * the executor's statement management and pooling features.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Session session = executor.session();       // returns the underlying Session (never null)
     * // Direct statement execution
     * ResultSet rs = session.execute("SELECT * FROM users");
     * }</pre>
     *
     * @return the Cassandra session instance
     */
    public Session session() {
        return session;
    }

    /**
     * Returns an asynchronous facade backed by this executor.
     *
     * <p>The returned {@link AsyncCassandraExecutor} exposes the same Cassandra operations
     * but executes statements through the driver's {@code executeAsync} API and returns
     * {@link com.landawn.abacus.util.ContinuableFuture} results, allowing non-blocking
     * composition of multiple Cassandra calls.</p>
     *
     * <p>The returned instance is owned by this executor; do not close it independently.
     * Its lifetime is bound to this {@code CassandraExecutor}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncCassandraExecutor async = executor.async(); // returns the same facade on every call (executor.async() == executor.async())
     *
     * ContinuableFuture<List<User>> future = async.list(User.class,
     *     "SELECT * FROM users WHERE status = ?", "active"); // non-blocking; resolve with future.get()
     * }</pre>
     *
     * @return the {@link AsyncCassandraExecutor} bound to this executor
     */
    public AsyncCassandraExecutor async() {
        return asyncCassandraExecutor;
    }

    /**
     * Returns the DataStax Driver 3.x object {@link Mapper} for the given annotated entity class.
     *
     * <p>This is the driver's built-in object mapper (resolved via the internal
     * {@link MappingManager}); the entity class must be annotated with the driver's mapping
     * annotations (e.g. {@code @Table}, {@code @PartitionKey}, {@code @Column}). The
     * mapper exposes CRUD-style methods ({@code save}, {@code get}, {@code delete}) and is
     * independent of the higher-level CQL helpers on this executor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * @Table(name = "users")
     * public class User {
     *     @PartitionKey
     *     private UUID id;
     *     private String name;
     *     // getters and setters
     * }
     *
     * Mapper<User> mapper = executor.mapper(User.class); // returns the driver's object Mapper for User
     * mapper.save(user);
     * User found = mapper.get(userId);                    // returns the row mapped to a User (or null if absent)
     * }</pre>
     *
     * @param <T> the type of the entity
     * @param targetClass the entity class (must carry driver 3.x mapping annotations)
     * @return the DataStax {@link Mapper} for the entity class
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, lacks the driver's {@code @Table}
     *         annotation, carries invalid mapping annotations, has no resolvable keyspace, or maps to a keyspace,
     *         table, or column that does not exist
     */
    public <T> Mapper<T> mapper(final Class<T> targetClass) throws IllegalArgumentException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return mappingManager.mapper(targetClass);
    }

    /**
     * Registers a JSON-based string codec for the specified Java class on this executor's
     * {@link CodecRegistry}.
     *
     * <p>The registered codec is a {@link StringCodec} that serializes objects of
     * {@code javaClazz} to JSON via {@code N.toJson(value)} and stores them in a CQL
     * {@code varchar} (text) column. On read, the JSON text is parsed back into
     * {@code javaClazz} via {@code N.fromJson(...)}. This avoids defining a Cassandra
     * User Defined Type (UDT) for arbitrary application objects.</p>
     *
     * <p>An entity property of a bean type stored through such a codec must be annotated with {@code @Column}: without it the
     * property is a sub-entity, which the statements this executor generates for an entity ({@code insert}, {@code update},
     * and select-all queries) leave out without an error (see <i>Entity-to-CQL mapping</i> in {@link CassandraExecutorBase}).
     * CQL text written by the caller, as in the example below, is not affected.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Register codec for custom class
     * executor.registerTypeCodec(Address.class);
     *
     * // Now Address objects can be used directly in CQL operations against a varchar column
     * Address address = new Address("123 Main St", "Springfield", "12345");
     * executor.execute("INSERT INTO users (id, name, address) VALUES (?, ?, ?)",
     *     UUID.randomUUID(), "John Doe", address);
     *
     * // Retrieve and deserialize automatically
     * User user = executor.findFirst(User.class,
     *     "SELECT * FROM users WHERE id = ?", userId).orElse(null);
     * // user.getAddress() returns the Address object automatically
     * }</pre>
     *
     * @param javaClazz the Java class for which to register a string-based codec
     * @throws IllegalArgumentException if {@code javaClazz} is {@code null} or a primitive type
     * @see #registerTypeCodec(CodecRegistry, Class)
     * @see StringCodec
     */
    public void registerTypeCodec(final Class<?> javaClazz) throws IllegalArgumentException {
        registerTypeCodec(codecRegistry, javaClazz);
    }

    /**
     * Registers a JSON-based string codec for the specified Java class in the given
     * {@link CodecRegistry}.
     *
     * <p>This static helper registers a {@link StringCodec} (JSON-over-{@code varchar})
     * in any codec registry, not just the one associated with this executor.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CodecRegistry registry = cluster.getConfiguration().getCodecRegistry();
     * CassandraExecutor.registerTypeCodec(registry, CustomData.class); // CustomData now (de)serializes as JSON varchar
     *
     * CassandraExecutor.registerTypeCodec(registry, null);                         // throws IllegalArgumentException (null class)
     * CassandraExecutor.registerTypeCodec((CodecRegistry) null, CustomData.class); // throws IllegalArgumentException (null registry)
     * }</pre>
     *
     * @param codecRegistry the codec registry to register the codec in
     * @param javaClazz the Java class to register a codec for
     * @throws IllegalArgumentException if {@code codecRegistry} or {@code javaClazz} is {@code null}, or
     *         {@code javaClazz} is a primitive type
     * @see StringCodec
     */
    public static void registerTypeCodec(final CodecRegistry codecRegistry, final Class<?> javaClazz) throws IllegalArgumentException {
        N.checkArgNotNull(codecRegistry, cs.codecRegistry);
        N.checkArgNotNull(javaClazz, cs.javaClazz);

        codecRegistry.register(new StringCodec<>(javaClazz));
    }

    /**
     * Extracts data from a ResultSet into a {@link Dataset} without per-column type hints.
     *
     * <p>This method iterates over all remaining rows in {@code resultSet}
     * and returns a {@link Dataset} that preserves column names and the raw values produced
     * by {@link Row#getObject(int)}. Nested {@link Row} values are recursively flattened
     * to {@code Object[]}.</p>
     *
     * <p>Because no target class is provided, scalar values retain their driver types.</p>
     *
     * <p>Rows are decoded as pages are consumed, without first collecting the driver rows.
     * If decoding a row fails, that row has been consumed, but later rows are not drained.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet rs = executor.execute("SELECT * FROM users");
     * Dataset dataset = CassandraExecutor.extractData(rs); // returns a Dataset with raw driver values, no type conversion
     * // Access data by column name
     * List<String> names = dataset.getColumn("name");
     * }</pre>
     *
     * @param resultSet the Cassandra ResultSet to extract data from
     * @return a {@link Dataset} containing all rows from the ResultSet
     * @throws IllegalArgumentException if {@code resultSet} is {@code null}
     * @throws RuntimeException if fetching a remaining result page or decoding a column value fails
     * @see #extractData(ResultSet, Class)
     */
    public static Dataset extractData(final ResultSet resultSet) throws IllegalArgumentException, RuntimeException {
        return extractData(resultSet, null);
    }

    /**
     * Extracts data from a ResultSet into a {@link Dataset}, using {@code targetClass} as a
     * per-column type hint.
     *
     * <p>This method iterates over all remaining rows in {@code resultSet}
     * and returns a {@link Dataset} preserving column names. When {@code targetClass} is a
     * bean class, each column value is converted to the declared type of the matching bean property, where one exists, by the
     * rules {@link #toEntity(Row, Class)} applies to that property, so a {@code Dataset} column holds what the entity's property
     * would: the class-level <i>Date, Timestamp, Inet and Blob Conversion</i> rules, a {@code time} column's time of day for a
     * date/time property, a parameterized collection, map, array or {@code Optional}-like property converted with its declared
     * element types, and a UDT or tuple value read as a field map, a bean or its CQL text. Nested {@link Row} values are
     * recursively converted to the matching property type. A {@code NULL} column stays {@code null} (it is not an empty
     * {@code Optional}-like value or a primitive default).</p>
     *
     * <p>Each column is typed by the property it names. A column a getter answers (the property's name, also with a get/set/is/has
     * prefix or in another case, or its {@code @Column} name) is typed by that getter's property. A column that names a property
     * backed only by a public field, by its own name or {@code @Column} name, is typed by that property even when a getter-backed
     * property answers the name only through a get/set/is/has-prefixed spelling (for example {@code haschildren} for
     * {@code hasChildren}, or {@code active_flag} for {@code @Column("active_flag") public String isActive} beside
     * {@code getActive()}), or only by ignoring case if the column names it exactly ({@code ID} for a {@code public String ID}
     * beside {@code getId()}); such a column is typed, as {@link #toEntity(Row, Class)} resolves it, by a property named after it
     * before one whose {@code @Column} name it is. Any other column is typed by the property the bean's {@code BeanInfo} resolves
     * it to, as toEntity resolves it, whether or not that property has a getter: so a column named after the
     * {@code @JsonXmlField} name or alias of a getter-backed property is typed by it ({@code nm} for
     * {@code @JsonXmlField(aliases = "nm") private Long name} reads as a {@code Long}), although binding a bean as named
     * parameters does not resolve such a name (see {@link #prepareStatement(String, Object...)}). A column matching no property
     * keeps its raw driver value.</p>
     *
     * <p>When {@code targetClass} is {@code null}, a {@link Map} class, or another non-bean class,
     * scalar values retain their driver types. Nested {@link Row} values become maps for a map
     * target, or {@code Object[]} when no bean-property type is available.</p>
     *
     * <p>Rows are mapped as pages are consumed, without first collecting the driver rows.
     * If mapping a row fails, that row has been consumed, but later rows are not drained. The {@code Dataset}'s columns are those
     * of the result set's column definitions; a row with other definitions (another column order, fewer or more columns) is read
     * by column name: a column it lacks is {@code null}, and one the result set's definitions do not have is left out.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet rs = executor.execute("SELECT * FROM users");
     * Dataset dataset = CassandraExecutor.extractData(rs, User.class); // returns a Dataset whose column values are converted to User property types
     * // Column types match User property types
     * List<User> users = dataset.toList(User.class);
     *
     * // With Map.class (or null) no per-column conversion is performed
     * // (re-execute the query: extractData consumes the ResultSet):
     * ResultSet rs2 = executor.execute("SELECT * FROM users");
     * Dataset raw = CassandraExecutor.extractData(rs2, Map.class);    // returns a Dataset with raw driver values
     * }</pre>
     *
     * @param resultSet the Cassandra ResultSet to extract data from
     * @param targetClass an entity class with getter/setter methods, a {@link Map} class,
     *                    or another non-bean class or {@code null} for no scalar type hint
     * @return a {@link Dataset} containing all rows from the ResultSet, with values converted
     *         to match {@code targetClass} property types when applicable
     * @throws IllegalArgumentException if {@code resultSet} is {@code null}
     * @throws RuntimeException if the driver fails to fetch a remaining result page, decoding a column value fails, or a column value
     *         cannot be converted to the type of the matching {@code targetClass} property
     */
    public static Dataset extractData(final ResultSet resultSet, final Class<?> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(resultSet, cs.resultSet);

        final boolean isMap = targetClass != null && Map.class.isAssignableFrom(targetClass);
        // WHY: Beans.isBeanClass also accepts an @Entity-annotated Map subclass. Such a target is a map target, as for readRow and
        // toList: typing its columns by its Map getters (isEmpty() -> "empty") turned a nested row into an Object[] (or a single value
        // of the getter's type) instead of a map.
        final boolean isEntity = !isMap && Beans.isBeanClass(targetClass);
        final ColumnDefinitions columnDefinitions = resultSet.getColumnDefinitions();
        final int columnCount = columnDefinitions.size();
        // Only a sizing hint: a faulty ResultSet reporting a negative count must not fail the extraction.
        final int initialRowCapacity = Math.max(0, resultSet.getAvailableWithoutFetching());

        final List<String> columnNameList = new ArrayList<>(columnCount);
        final List<List<Object>> columnList = new ArrayList<>(columnCount);
        final Class<?>[] columnClasses = new Class<?>[columnCount];
        // The declared property type for parameterized containers, typed object arrays, and Optional/Nullable/Holder wrappers.
        final Type<?>[] columnTypes = new Type<?>[columnCount];
        final Map<String, String> columnToPropNameMap = isEntity ? QueryUtil.columnToPropNameMap(targetClass) : null;
        BeanInfo entityInfo = null;

        for (int i = 0; i < columnCount; i++) {
            columnNameList.add(columnDefinitions.getName(i));
            columnList.add(new ArrayList<>(initialRowCapacity));
            if (isEntity) {
                final String columnName = columnNameList.get(i);
                Method method = Beans.getPropGetter(targetClass, columnName);
                String propName = null;

                if (fieldOnlyPropInfoShadowedByGetterAlias(targetClass, columnName, method) != null) {
                    // WHY: the getter lookup also accepts a get/set/is/has-prefixed spelling, so the column "haschildren" of a
                    // field-only property hasChildren was typed by a getter-backed property children (and failed to convert or
                    // was mis-typed), while toEntity, whose BeanInfo lookup ranks the exact name first, writes hasChildren.
                    // Type the column by that field-only property, as toEntity resolves it (the branch below). Same rule as the
                    // 4.x executor.
                    method = null;
                } else if (method == null) {
                    propName = columnToPropNameMap.get(columnName);
                    method = propName == null ? null : Beans.getPropGetter(targetClass, propName);

                    if (fieldOnlyPropInfoShadowedByGetterAlias(targetClass, propName, method) != null) {
                        // WHY: the same prefix/case-tolerant getter lookup on the @Column route took a field-only property over too:
                        // the column "active_flag" of @Column("active_flag") public String isActive was typed by getActive() (an
                        // Integer), while toEntity writes isActive. Resolve the column in the branch below, in toEntity's order (a
                        // property named after the column first, then the field-only property its @Column name maps to). Same rule
                        // as the 4.x executor.
                        method = null;
                    }
                }

                if (method != null) {
                    final Class<?> getterClass = method.getReturnType();
                    final java.lang.reflect.Type genericReturnType = method.getGenericReturnType();
                    PropInfo resolvedPropInfo = null;

                    if (genericReturnType instanceof java.lang.reflect.TypeVariable || genericReturnType instanceof java.lang.reflect.GenericArrayType) {
                        // WHY: a property declared by a generic superclass (K getKey() in Base<K>, the bean extends Base<byte[]>) has an
                        // erased getter (Object), which every value is an instance of, so its column kept the raw driver value (a blob
                        // as a ByteBuffer for a byte[] key, an inet as an InetAddress for a String key) where toEntity converts it for the
                        // property's resolved class (PropInfo.clazz). Use that class, and its declared type for a wrapper, instead.
                        if (entityInfo == null) {
                            entityInfo = ParserUtil.getBeanInfo(targetClass);
                        }

                        resolvedPropInfo = entityInfo.getPropInfo(Beans.getPropNameByMethod(method));
                    }

                    final Type<?> propType;

                    if (resolvedPropInfo != null && resolvedPropInfo.clazz != getterClass && getterClass.isAssignableFrom(resolvedPropInfo.clazz)) {
                        columnClasses[i] = resolvedPropInfo.clazz;
                        propType = resolvedPropInfo.type;
                    } else {
                        columnClasses[i] = getterClass;
                        propType = resolvedPropType(targetClass, method);
                    }

                    columnTypes[i] = propType != null
                            && (!propType.parameterTypes().isEmpty() || propType.isObjectArray() || isObjectWrapperClass(columnClasses[i])) ? propType : null;
                } else {
                    // WHY: a property backed only by a public field has no getter, so its column kept the raw driver value (a blob as a
                    // ByteBuffer for a byte[] field, an inet as an InetAddress for a String one) where toEntity converts it. Resolve the
                    // column as toEntity does: the bean's own property names, then the @Column names; a column matching none stays raw.
                    // Same rule as the 4.x executor.
                    if (entityInfo == null) {
                        entityInfo = ParserUtil.getBeanInfo(targetClass);
                    }

                    PropInfo propInfo = entityInfo.getPropInfo(columnName);

                    if (propInfo == null && propName != null) {
                        propInfo = entityInfo.getPropInfo(propName);
                    }

                    columnClasses[i] = propInfo == null ? null : propInfo.clazz;
                    columnTypes[i] = propInfo != null
                            && (!propInfo.type.parameterTypes().isEmpty() || propInfo.type.isObjectArray() || isObjectWrapperClass(propInfo.clazz))
                                    ? propInfo.type
                                    : null;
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
        // WHY: the columns were resolved by index from the result set's definitions; a row with other definitions (another
        // column order, fewer or more columns) was read under them: its values under the wrong names, converted by another
        // column's CQL type, or failing with IndexOutOfBoundsException. Such a row is read by its own definitions, by column
        // name, as the class-based row mappers read it (createRowMapper, identity check): a column it lacks is null, and one the
        // result set's definitions do not have is not added. The index map is built once per distinct definitions instance.
        // Same rule as the 4.x executor.
        ColumnDefinitions otherDefinitions = null;
        int[] otherIndexes = null;

        // Convert as pages are consumed so encoded driver rows are not retained alongside the entire Dataset.
        for (final Row row : resultSet) {
            final ColumnDefinitions rowDefinitions = row.getColumnDefinitions();
            ColumnDefinitions definitions = columnDefinitions;
            int[] indexes = null;

            // A row without definitions (none to resolve its columns by) is read by position.
            if (rowDefinitions != null && rowDefinitions != columnDefinitions) {
                if (rowDefinitions != otherDefinitions) {
                    otherIndexes = columnIndexes(columnDefinitions, rowDefinitions);
                    otherDefinitions = rowDefinitions;
                }

                definitions = rowDefinitions;
                indexes = otherIndexes;
            }

            for (int c = 0; c < columnCount; c++) {
                // i: this row's index of the Dataset's column c (-1: the row lacks it).
                final int i = indexes == null ? c : indexes[c];
                propValue = i < 0 ? null : row.getObject(i);

                if (propValue instanceof Row && (columnClasses[c] == null || !columnClasses[c].isAssignableFrom(Row.class))) {
                    columnList.get(c).add(readRow((Row) propValue, columnClasses[c]));
                } else if (propValue == null || targetClass == null || isMap || columnClasses[c] == null) {
                    columnList.get(c).add(propValue);
                } else if ((propValue instanceof UDTValue || propValue instanceof TupleValue) && !columnClasses[c].isInstance(propValue)) {
                    // WHY: a UDT or tuple value is converted by the rules toEntity applies (toStructValue): convertValue's
                    // raw-class N.convert kept it whole in a List<Addr>, List<String> or Object[] property (toEntity: an Addr, its CQL
                    // text, an Object[] of it) and as the bare value in a Map<String, Object>[] (toEntity: an array of its field map).
                    if (structTypes[c] == null) {
                        // Resolved once per column (at its first UDT or tuple value), not per row.
                        structTypes[c] = columnTypes[c] != null ? columnTypes[c] : N.typeOf(columnClasses[c]);
                    }

                    columnList.get(c).add(toElementValue(structTypes[c], propValue, definitions.getType(i)));
                } else if (columnTypes[c] != null && (propValue instanceof Collection || propValue instanceof Map
                        || (columnClasses[c].isArray() && !columnClasses[c].getComponentType().isPrimitive() && !(propValue instanceof ByteBuffer))
                        || isObjectWrapperClass(columnClasses[c]) || !columnClasses[c].isInstance(propValue))) {
                    // Convert parameterized containers, typed arrays and Optional/Nullable/Holder wrappers with the declared element
                    // types so Dataset columns match toEntity instead of retaining raw ByteBuffer/Date/InetAddress elements. WHY: a blob
                    // for a parameterized collection property (List<byte[]>) fell to convertValue, which stored a List holding the raw
                    // ByteBuffer (heap pollution), where toEntity stores the collection of the one blob converted to the element type
                    // (the blob's byte[]). Same rule as the 4.x executor. WHY: so did any other single value for a parameterized
                    // type: convertValue's raw-class N.convert put an int column's Integer into a List<String> property (and kept text
                    // "[1, 2]" whole in a List<Integer>), where toEntity holds "3" ([1, 2]); toElementValue converts every value that is
                    // not already of the property's class with the declared type, as toEntity does (a UDT or tuple value: the branch
                    // above).
                    columnList.get(c).add(toElementValue(columnTypes[c], propValue, definitions.getType(i)));
                } else if (columnClasses[c].isAssignableFrom(propValue.getClass())) {
                    columnList.get(c).add(propValue);
                } else {
                    columnList.get(c).add(decodeValue(propValue, columnClasses[c], definitions, i));
                }
            }
        }

        // The lists were built here, one independent ArrayList per column, and are never exposed or mutated afterwards:
        // adopt them (same validation as the constructor) instead of letting the public constructor copy every column.
        return RowDataset.fromOwnedColumns(columnNameList, columnList);
    }

    // For each column of expected, the index of the first column of the same name (compared exactly: ColumnDefinitions.getIndexOf
    // reads a name as a CQL identifier, case-insensitive unless quoted) in actual, or -1.
    private static int[] columnIndexes(final ColumnDefinitions expected, final ColumnDefinitions actual) {
        final int[] indexes = new int[expected.size()];
        final int actualCount = actual.size();

        for (int i = 0; i < indexes.length; i++) {
            final String name = expected.getName(i);
            indexes[i] = -1;

            for (int j = 0; name != null && j < actualCount; j++) {
                if (name.equals(actual.getName(j))) {
                    indexes[i] = j;
                    break;
                }
            }
        }

        return indexes;
    }

    /**
     * Converts every row of {@code resultSet} into an instance of {@code targetClass}
     * and returns them as a {@link List}.
     *
     * <p>Supported {@code targetClass} values are:</p>
     * <ul>
     *   <li>{@link Row}, {@link Object}, or another supertype of {@code Row} — rows are returned unchanged (the list
     *       {@link ResultSet#all()} returns is returned: a new list of the remaining rows, or the driver's immutable empty list when
     *       none remains; every other target gets a new mutable list, empty or not)</li>
     *   <li>An object array class (such as {@code Object[]} or {@code String[]}) — each row becomes an array of column values,
     *       each converted to the array's component type. A primitive array class such as {@code long[]} is a single-value
     *       type (see the last item): the one column's value is converted to it.
     *       For {@code Object[]} targets, nested {@link Row}s are recursively flattened to {@code Object[]}.
     *       Other array targets preserve nested rows assignable to the component type (such as {@code Row[]} or
     *       {@code GettableData[]}); otherwise nested rows are mapped to the component type, including beans and arrays.</li>
     *   <li>A {@link Collection} class — each row becomes a new collection of column values</li>
     *   <li>A {@link Map} class — each row becomes a new map keyed by column name</li>
     *   <li>For an immutable collection or map class (such as {@code ImmutableList}, {@code ImmutableSet} or {@code ImmutableMap}),
     *       each row is an instance of that class holding the same values</li>
     *   <li>A JavaBean class — each row is mapped via {@link #toEntity(Row, Class)}</li>
     *   <li>Any single-value type — used only when the result set has exactly one column;
     *       the column value is converted to {@code T}. A {@code NULL} column becomes the default value of
     *       {@code T}: the primitive default for a primitive target (for example, {@code 0} for {@code int.class}),
     *       an empty value for {@code Optional}, {@code Nullable}, {@code OptionalInt} and similar types, and
     *       {@code null} for wrappers and other reference types.</li>
     * </ul>
     *
     * <p>Single-value conversion is applied independently to each row, including rows decoded by a custom codec.
     * An earlier value that already has the requested type does not change how later values or {@code NULL}s are mapped.</p>
     *
     * <p>For mapped targets, remaining rows are converted as pages are consumed, without first collecting
     * the driver rows. If mapping a row fails, that row has been consumed, but later rows are not drained.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Convert to entity list
     * ResultSet rs = executor.execute("SELECT * FROM users");
     * List<User> users = CassandraExecutor.toList(rs, User.class);   // returns one User per row
     *
     * // Convert to Map list (re-execute the query: toList consumes the ResultSet)
     * ResultSet rs2 = executor.execute("SELECT * FROM users");
     * List<Map> maps = CassandraExecutor.toList(rs2, Map.class);     // returns one Map<String,Object> per row
     *
     * // Convert single column to value list
     * ResultSet names = executor.execute("SELECT name FROM users");
     * List<String> nameList = CassandraExecutor.toList(names, String.class); // returns one String per row
     *
     * // Single-value type but multiple columns selected -> error
     * ResultSet multi = executor.execute("SELECT id, name FROM users");
     * CassandraExecutor.toList(multi, String.class); // throws IllegalArgumentException (more than one column)
     * }</pre>
     *
     * @param <T> the target type
     * @param resultSet the Cassandra ResultSet to convert
     * @param targetClass the per-row target type (see supported types above); must not be {@code null}
     * @return a list of converted rows
     * @throws IllegalArgumentException if {@code resultSet} or {@code targetClass} is {@code null}, if {@code targetClass} is a single-value
     *         type but the result set does not have exactly one column, or if a map or collection {@code targetClass} rejects a column value
     *         (a {@code NULL} column in a {@code ConcurrentHashMap} or an {@code ArrayBlockingQueue}, or values a {@code TreeSet} cannot
     *         compare, for example)
     * @throws RuntimeException if the driver fails to fetch a remaining result page, a column value cannot be converted
     *         to the requested Java type, or a bean property cannot be read or written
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
     * <li><strong>Name variants:</strong> a column name also matches a property case-insensitively or in its
     *     snake_case form (e.g., {@code first_name} to {@code firstName}), or by the property's declared {@code @Column}
     *     name (see {@link QueryUtil#columnToPropNameMap(Class)}); no executor naming policy is involved, since this
     *     method is static</li>
     * <li><strong>Nested properties:</strong> Dot-notation property paths (e.g., {@code "address.city"})
     *     when no direct property is found; the value is converted for the path's last property as a top-level column
     *     value is, and a path that does not resolve, or whose last property is read-only, is ignored. A missing intermediate
     *     bean is created through its no-args constructor and assigned first, and the value is then written into the instance its
     *     owner holds (so a setter that stores a copy of the bean keeps the value; the created one when the getter returns a new
     *     copy on every read). A path through a collection property is left whole to the dependency's path setter, which writes
     *     into the first element of the collection, or into a new bean it adds when the collection is missing or empty; in a
     *     builder-based target bean it reads the first property of the path from the builder and fails the row with
     *     {@link ClassCastException}</li>
     * <li><strong>Null values:</strong> a {@code NULL} column sets the property to the default value of its type:
     *     {@code null} for a wrapper or other reference type, the primitive default for a primitive property (for
     *     example, {@code 0} for an {@code int}), and an empty value for an {@code Optional}-like property</li>
     * <li><strong>Type conversion:</strong> a column value is converted to the property type (see the class documentation
     *     for the {@code date}, {@code timestamp}, {@code inet} and {@code blob} rules; a {@code blob} read into a {@code String}
     *     property is the base64 text of its bytes, one read into a collection property of another element type is its only
     *     element converted to that type, one read into an {@code Optional}, {@code Nullable} or {@code Holder} property is that
     *     wrapper of the blob converted to its element type (an {@code Optional<ByteBuffer>} the buffer, a
     *     {@code Nullable<byte[]>} its bytes), one read into an {@code Object[]} property is that array of the buffer itself, and
     *     one read into a number, date/time, {@code UUID}, typed object-array (for example {@code String[]}) or other property
     *     without a blob form fails the row with {@link IllegalArgumentException}), for top-level and nested properties alike. A
     *     collection or map column read
     *     into a property declared as a parameterized collection or map (for example {@code List<byte[]>} or
     *     {@code Map<String, String>}) or as an object array has each element, key and value converted by the same rules for the
     *     declared element type, nested containers included (a {@code list<timestamp>} into a {@code List<LocalDateTime>}, a
     *     {@code set<inet>} into a {@code Set<String>}, a {@code list<time>} into a {@code List<LocalTime>}); the driver's
     *     collection is set unchanged when every element already has its declared type, and otherwise a new one of the declared
     *     kind holding the converted elements in the driver's order. A single (non-collection) column other than a text, blob, UDT
     *     or tuple one read into such a collection or object-array property is its only element, converted by the same rules (a
     *     {@code time} into a {@code LocalTime[]}, a {@code timestamp} into a {@code List<LocalDateTime>}, an {@code int} into a
     *     {@code List<String>}); a text column is parsed as the container's text form. An element that cannot be converted fails
     *     the row as a top-level value would</li>
     * <li><strong>UDT and tuple values</strong> (a column, a UDT field or a collection element the driver decodes as a
     *     {@link UDTValue} or {@link TupleValue}): kept for a property of their own class or {@code Object}; otherwise a UDT read
     *     into a map property is its field map (field name to field value, in field order, each value converted to the map's value
     *     type), one read into a bean property is that bean, read as a {@link UDTCodec} for the bean class reads it, a UDT or
     *     tuple read into a {@code String} property is its CQL text, and one read into a parameterized collection or object-array
     *     property is the only element, converted by these rules ({@code List<Addr>}, {@code Map<String, Object>[]}); a tuple
     *     read into a map or bean property fails the row with {@code ParsingException} (it has no field names). {@link
     *     #extractData(ResultSet, Class)} converts them alike</li>
     * <li><strong>Nested {@link Row} values:</strong> Recursively converted via {@link #readRow(Row, Class)}
     *     to the property type</li>
     * <li><strong>Read-only properties:</strong> a column matching a property that cannot be written (for example a
     *     getter-only property) is skipped, whatever its {@code @JsonXmlField} direction</li>
     * </ul>
     *
     * <p>Note: a UDT column of a type with a registered {@link UDTCodec} is decoded by that codec to its Java class; an
     * unregistered one is a {@link UDTValue}, converted to the property's type as above.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ResultSet resultSet = session.execute("SELECT id, name, email FROM users WHERE id = ?", userId);
     * Row row = resultSet.one();
     *
     * if (row != null) {
     *     User user = CassandraExecutor.toEntity(row, User.class); // returns a populated User instance (never null for a non-null row)
     *     System.out.println("User: " + user.getName() + " (" + user.getEmail() + ")");
     * }
     *
     * // With UDT (User Defined Type)
     * Row addressRow = session.execute("SELECT id, name, address FROM users WHERE id = ?", userId).one();
     * User userWithAddress = CassandraExecutor.toEntity(addressRow, User.class); // returns a User with nested properties populated
     * // the address UDT is mapped to an Address object only when a UDTCodec for Address is registered
     *
     * // Batch conversion
     * ResultSet allUsers = session.execute("SELECT * FROM users");
     * for (Row userRow : allUsers) {
     *     User user = CassandraExecutor.toEntity(userRow, User.class);
     *     System.out.println(user);
     * }
     *
     * // Edge case: a null row throws IllegalArgumentException
     * CassandraExecutor.toEntity((Row) null, User.class); // throws IllegalArgumentException
     *
     * // Edge case: a null entity class is rejected as an illegal argument
     * CassandraExecutor.toEntity(row, (Class<User>) null); // throws IllegalArgumentException ('entityClass' cannot be null)
     * }</pre>
     *
     * @param <T> the entity type
     * @param row the Cassandra Row to convert
     * @param entityClass the target entity class with getter/setter methods (must not be {@code null})
     * @return an instance of the entity class populated with row data
     * @throws IllegalArgumentException if {@code row} or {@code entityClass} is {@code null}, or {@code entityClass} is
     *         not a bean class (it has no property getter/setter methods or public fields, or it is a {@code Map} type, including an
     *         {@code @Entity}-annotated {@code Map} subclass; use {@link #toMap(Row, IntFunction)} for a map)
     * @throws RuntimeException if a column value cannot be converted to the requested Java type or a bean property cannot be read or written
     */
    public static <T> T toEntity(final Row row, final Class<T> entityClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(row, cs.row);
        N.checkArgNotNull(entityClass, cs.entityClass);

        if (Map.class.isAssignableFrom(entityClass)) {
            // WHY (2026-10-27): Beans.isBeanClass (and so ParserUtil.getBeanInfo) also accepts an @Entity-annotated Map subclass, which
            // is then built as an immutable bean of its Map accessors (keySet, size, ...) and failed with a misleading
            // UnsupportedOperationException ("No all arguments constructor found"); getBeanInfo rejects a plain Map type (HashMap)
            // with IllegalArgumentException. Reject every Map type alike, as the 4.x executor and the DynamoDB and MongoDB toEntity
            // do. The row readers (toList, findFirst, ...) fill a Map row type instead.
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
            propName = columnDefinitions.getName(i);
            propValue = row.getObject(i);

            propInfo = entityInfo.getPropInfo(propName);

            if (propInfo == null && (fieldName = column2FieldNameMap.get(propName)) != null) {
                propName = fieldName;
                propInfo = entityInfo.getPropInfo(propName);
            }

            if (propInfo == null) {
                if (propName.indexOf(SK._PERIOD) > 0) { //NOSONAR
                    final List<PropInfo> chain = entityInfo.getPropInfoChain(propName);
                    final Object nestedValue = toNestedPropValue(chain, propValue, columnDefinitions, i);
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
                // BLOB -> byte[], TIME -> date/time types, and the blob/inet/date/timestamp pairs of isMisconvertedDriverValue are
                // converted here: PropInfo.setPropValue's own conversion turns a ByteBuffer into null (into "" for a String), reads a
                // time's nanosecond count as epoch milliseconds, renders an InetAddress as "/address" and fails for those date/timestamp
                // pairs. A collection or map has its elements converted for the property's declared element types.
                propInfo.setPropValue(entity, toPropValue(propInfo, propValue, columnDefinitions, i));
            } else {
                propInfo.setPropValue(entity, readRow((Row) propValue, parameterType));
            }
        }

        return entityInfo.finishBeanResult(entity);
    }

    /**
     * Converts the value of a dotted (nested-path) column, which {@link BeanInfo#setPropValue(Object, String, Object, boolean)}
     * stores, as a top-level column value is converted ({@link #toPropValue(PropInfo, Object, ColumnDefinitions, int)}), for the
     * (element) type of the path's last property ({@code chain}, from {@link BeanInfo#getPropInfoChain(String)}). A path that does
     * not resolve, or whose last property is read-only, keeps the value unchanged; the setter then ignores it, as before.
     * @throws RuntimeException if {@code value} cannot be converted to the last property's class
     */
    private static Object toNestedPropValue(final List<PropInfo> chain, final Object value, final ColumnDefinitions columnDefinitions, final int index)
            throws RuntimeException {
        // WHY: BeanInfo.setPropValue(path) stores the value through the last property's PropInfo.setPropValue, whose N.convert
        // conversion is the one the top-level path corrects, so a nested property got none of those conversions: an inet column
        // became "/127.0.0.1", a date into a LocalDateTime threw DateTimeParseException, a time's nanosecond count was read as
        // epoch milliseconds and a BLOB into a byte[] became null. The read-only check is the setter's own (it skips such a
        // property without converting), so a value it ignores is not converted, and cannot fail, here either.
        if (chain.isEmpty()) {
            return value;
        }

        final PropInfo leaf = chain.get(chain.size() - 1);

        return isReadOnlyProperty(leaf) ? value : toPropValue(leaf, value, columnDefinitions, index);
    }

    // A getter-only (computed) property, e.g. one inherited from an @Entity superclass (abacus-common 8.1.0), is in
    // propInfoList, so generated INSERT/SELECT statements (and UDT serialization) include its column; but
    // PropInfo.setPropValue throws UnsupportedOperationException for it, which failed the whole row on read. Its value is
    // skipped on read, as the JSON parser does. Since abacus-common 8.2.1 a field-backed property can be read-only too
    // (@AccessFieldByMethod without a setter), so the public isReadOnlyProperty flag is used rather than "no field".
    // WHY no direction test: an explicit DESERIALIZE_ONLY cannot make the property writable; setPropValue still throws,
    // which failed the whole row. A read-only property is skipped whatever its direction, as by the HBase, DynamoDB and
    // MongoDB executors.
    private static boolean isReadOnlyProperty(final PropInfo propInfo) {
        return propInfo.isReadOnlyProperty;
    }

    /**
     * Converts a Cassandra Row to a {@link HashMap} of column name to value.
     *
     * <p>This convenience overload delegates to {@link #toMap(Row, IntFunction)} using
     * {@link IntFunctions#ofMap()}, which returns a {@link HashMap}. The returned map
     * therefore does <em>not</em> preserve column order. Nested {@link Row} values are
     * recursively converted to maps via the same supplier.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Row row = resultSet.one();
     * Map<String, Object> map = CassandraExecutor.toMap(row); // returns a HashMap of column name -> value (column order NOT preserved)
     * Object value = map.get("column_name");
     *
     * CassandraExecutor.toMap((Row) null); // throws IllegalArgumentException (null row)
     * }</pre>
     *
     * @param row the Cassandra Row to convert
     * @return a {@link HashMap} containing all column name-value pairs from the row
     * @throws IllegalArgumentException if {@code row} is {@code null}
     * @throws RuntimeException if reading the row metadata or decoding a column value fails
     * @see #toMap(Row, IntFunction)
     */
    public static Map<String, Object> toMap(final Row row) throws IllegalArgumentException, RuntimeException {
        return toMap(row, IntFunctions.ofMap());
    }

    /**
     * Converts a Cassandra Row to a Map using a caller-supplied map factory.
     *
     * <p>The {@code supplier} receives the expected column count and must return a fresh,
     * mutable {@link Map} instance. Use this overload when you need a specific map
     * implementation (e.g., {@link java.util.LinkedHashMap LinkedHashMap} to preserve
     * column order, or {@link java.util.TreeMap TreeMap} for sorted keys). Nested
     * {@link Row} values are recursively converted using the same supplier.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Row row = resultSet.one();
     * // Use LinkedHashMap to preserve column order
     * Map<String, Object> map = CassandraExecutor.toMap(row, LinkedHashMap::new); // returns a LinkedHashMap (column order preserved)
     *
     * // Use TreeMap for sorted keys
     * Map<String, Object> sortedMap = CassandraExecutor.toMap(row, size -> new TreeMap<>()); // returns a TreeMap (keys sorted)
     * }</pre>
     *
     * @param row the Cassandra Row to convert
     * @param supplier factory invoked with the expected column count to create the target map
     * @return a Map containing all column name-value pairs from the row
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
            propName = columnDefinitions.getName(i);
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
     * The driver values that {@code N.convert} maps wrongly are handled here too (see {@link #isMisconvertedDriverValue}):
     * a {@code ByteBuffer} (a CQL {@code blob}) converted to {@code String} is the base64 text of its remaining bytes, its position
     * unchanged ({@code N.convert} encodes only the bytes before the position, so a blob read into a {@code String} became
     * {@code ""}), and so is one converted to another type that a {@code String} is an instance of and the buffer is not (a
     * {@link CharSequence} or {@code Serializable}), and a {@code StringBuilder} or {@code StringBuffer} (a {@code CharSequence} type
     * abacus builds from text) receives that text as such; a {@code ByteBuffer} converted to {@code java.util.Optional}, an abacus
     * {@code Optional} or {@code Nullable}, or a {@code Holder} is that wrapper of the buffer itself, since a class declares no
     * element type (a value for a declared wrapper type, such as a bean property, is converted to its element type instead: see
     * {@link #toWrapperValue(Class, Type, Object, DataType)}); a {@code ByteBuffer}
     * converted to any other type that it is not an instance of is rejected with {@link IllegalArgumentException} ({@code N.convert}
     * converted the empty text before its position, into {@code null}, a primitive default or an empty value), except a collection
     * type or an array type whose element type the buffer is, which holds the buffer as its only element, and a type whose abacus
     * {@code Type} is a class of the application's own (not one in {@code com.landawn.abacus.type}, which also holds the {@code Type}
     * that {@code TypeFactory.registerType} builds from to/from-string functions), which {@code N.convert} converts with that
     * {@code Type}; text (a {@code String}, {@code StringBuilder} or {@code StringBuffer}) converted to a {@code ByteBuffer} is
     * base64, decoded into a buffer positioned at 0 ({@code N.convert} leaves the buffer at its limit, with nothing remaining); an
     * {@link InetAddress} converted to {@code String}, or to another text target (see {@link #isTextTarget(Class, Object)}: a
     * {@code CharSequence} or {@code Comparable}, a {@code StringBuilder} or {@code StringBuffer}), is its
     * {@link InetAddress#getHostAddress() host address}; a CQL {@code timestamp} (a {@link Date} itself, as the driver decodes it)
     * converted to a text target is the instant's ISO-8601 text with its milliseconds ({@code 2020-01-02T03:04:05.678Z}, as the
     * 4.x executor reads it; {@code N.convert} formats a {@code Date} to the second), which {@link #toBindValue} does not apply
     * to a {@code Date} bound to a {@code text} column; a CQL
     * {@code date} (the driver's {@link LocalDate}) converted to a {@code java.time.LocalDateTime} is the start of that day, and to
     * an {@code Instant}, {@code ZonedDateTime} or {@code OffsetDateTime} the start of that day in the JVM default time zone; a CQL
     * {@code date} converted to a {@code java.time.LocalDate} is that day, whatever its year, and to a {@code Date} (including
     * {@code java.sql.Date} and {@code Timestamp}) or {@code Calendar} is converted from that {@code java.time.LocalDate}, as by the
     * 4.x executor, which supports the years 1 to 9999 ({@code N.convert} parses the driver value's text, which has no four-digit year
     * outside 1000-9999); a
     * CQL {@code timestamp} (a {@link Date}) converted to an {@code OffsetTime} is that instant's time of day in the JVM default
     * time zone. Every other conversion is delegated to {@code N.convert}.
     * @throws IllegalArgumentException if {@code value} is a {@code ByteBuffer} and {@code targetClass} has no blob form (see above)
     * @throws RuntimeException if {@code value} cannot be converted to {@code targetClass}
     */
    @SuppressWarnings("unchecked")
    private static <T> T convertValue(final Object value, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        if (targetClass == byte[].class && value instanceof final ByteBuffer byteBuffer) {
            return (T) remainingBytes(byteBuffer);
        } else if (targetClass == ByteBuffer.class && value instanceof final byte[] bytes) {
            return (T) ByteBuffer.wrap(bytes);
        } else if (targetClass == ByteBuffer.class && value instanceof final CharSequence chars && isBlobTextClass(value.getClass())) {
            // WHY: N.convert(text, ByteBuffer.class) base64-decodes the text into a buffer positioned at its limit, so a text column
            // read into a ByteBuffer target or property (the base64 text a ByteBuffer bound to a text column is stored as) came back
            // with nothing remaining, and bound to a blob column it wrote an empty blob. Decode into a buffer positioned at 0, as
            // toBindValue decodes text for a blob column; text that is not base64 fails with IllegalArgumentException as before.
            // Same rule as the 4.x executor.
            return (T) ByteBuffer.wrap(Strings.base64Decode(chars.toString()));
        } else if (targetClass == String.class && value instanceof final ByteBuffer byteBuffer) {
            // WHY: N.convert(ByteBuffer, String.class) base64-encodes only the bytes before the position, and a driver-decoded blob
            // is positioned at 0, so a blob read into a String target or property became "". Encode the remaining bytes (the blob's
            // content, as for a byte[] target above) through a duplicate, leaving the caller's buffer untouched; base64 is the text
            // form a String bound to a blob column is decoded from (see toBindValue). Same rule as the 4.x executor.
            return (T) Strings.base64Encode(remainingBytes(byteBuffer));
        } else if (value instanceof final ByteBuffer byteBuffer && !targetClass.isInstance(byteBuffer) && !Collection.class.isAssignableFrom(targetClass)
                && !(targetClass.isArray() && targetClass.getComponentType().isInstance(byteBuffer)) && isBuiltinType(targetClass)) {
            // WHY (2026-10-27): N.convert converts any other target from the buffer's text, the base64 of the bytes BEFORE its position:
            // "" for a blob the driver decodes (positioned at 0). That empty text became null for a number, date/time, UUID, Map or
            // String[] target, the primitive default (0) for a primitive one and "" or Optional.of("") for a CharSequence or
            // Optional-like one, so a blob read into such a target or bean property was silently lost, and a ByteBuffer bound to an int,
            // bigint, timestamp, uuid, map, time ... column was bound as NULL (a null was written). A target that String satisfies
            // (CharSequence, Serializable, ...) gets the base64 text, as a String target does above; a StringBuilder or StringBuffer
            // gets it too, and an Optional-like wrapper holds the converted blob (both below). Any other target has no blob form and is
            // rejected: a read fails, and toBindValue keeps the original buffer, which the driver rejects (CodecNotFoundException) as it does
            // without conversion. A collection or array target that holds the buffer as its single element (N.convert wraps it) is
            // unchanged, and so is a class whose abacus Type is a class of the application's own (registered with
            // TypeFactory.registerType), which may build its value from the buffer itself; a Type that registerType builds from
            // to/from-string functions converts from the empty text and is rejected. Same rule as the 4.x executor.
            if (targetClass.isAssignableFrom(String.class)) {
                return (T) Strings.base64Encode(remainingBytes(byteBuffer));
            } else if (CharSequence.class.isAssignableFrom(targetClass) && N.typeOf(targetClass).isCharSequence()) {
                // WHY: a StringBuilder or StringBuffer is a CharSequence too, but no String is one, so the rule above rejected it
                // (earlier versions: an empty one). It gets the base64 text as that type, which abacus builds from text; a CharSequence class abacus
                // does not build from text (a CharBuffer: N.convert fails, "Conversion returned java.lang.String") is rejected below.
                // Same rule as the 4.x executor.
                return N.convert(Strings.base64Encode(remainingBytes(byteBuffer)), targetClass);
            } else if (isObjectWrapperClass(targetClass)) {
                // WHY: a wrapper bound to a blob column binds its content (toBindValue), so a blob reads back into one; see
                // toWrapperValue. A class declares no element type (a single-value Optional.class target), so the wrapper holds the
                // buffer itself, as an Object target does. Same rule as the 4.x executor.
                return (T) toWrapperValue(targetClass, null, byteBuffer, null);
            }

            throw new IllegalArgumentException(
                    "Cannot convert a blob (ByteBuffer of " + byteBuffer.remaining() + " bytes) to " + ClassUtil.getCanonicalClassName(targetClass)
                            + ": that type has no blob form (a blob reads, for example, as byte[], ByteBuffer or its base64 text, alone or in a"
                            + " collection or an Optional, Nullable or Holder)");
        } else if (value instanceof final byte[] bytes && isBlobTextTarget(targetClass)) {
            // WHY: a byte[] read here is a blob a registered codec decoded (a custom type's codec, or the elements of a
            // collection codec); N.convert rendered it as its array text ("[65, 66]") for a String, Optional<String> or List<String>
            // target, where the same blob decoded as the driver's ByteBuffer reads as its base64 text ("QUI="). Read it by that blob
            // rule. Not for a byte[] bound to a text column, which toBindValue keeps converting by N.convert. Same rule as the 4.x
            // executor.
            return convertValue(ByteBuffer.wrap(bytes), targetClass);
        } else if (value instanceof final InetAddress inetAddress && isTextTarget(targetClass, inetAddress)) {
            // WHY: N.convert renders InetAddress.toString(), "hostname/address" ("/127.0.0.1" for an inet value the driver decodes),
            // which is not an address literal (Cassandra rejects it for an inet column). The host address is the value's text form,
            // the one CqlBuilder renders for an inet literal and the 4.x executor returns.
            // WHY: for every text target, not only String: a CharSequence or Comparable target or property, and a StringBuilder or
            // StringBuffer one, still received "/127.0.0.1" (the blob rule above already covers exactly these targets).
            final String hostAddress = inetAddress.getHostAddress();

            return targetClass.isAssignableFrom(String.class) ? (T) hostAddress : N.convert(hostAddress, targetClass);
        } else if (isTimestampValue(value) && isTextTarget(targetClass, value)) {
            // WHY: N.convert formats a java.util.Date to the second ("2020-01-02T03:04:05Z"), so a timestamp column (which the
            // driver decodes as a Date) read into a String, CharSequence, StringBuilder or StringBuffer target or property, an
            // Optional<String>, an element of a List<String> or a text value of a UDT field map lost its milliseconds, and the text
            // bound back to a timestamp column stored another instant. It is the instant's ISO-8601 text ("2020-01-02T03:04:05.678Z",
            // without the fraction for a whole second), which the 4.x executor gives for the same stored value and N.convert parses
            // back. Only reads: a Date bound to a text column keeps N.convert's text (see toBindValue).
            final String text = java.time.Instant.ofEpochMilli(((Date) value).getTime()).toString();

            return targetClass.isAssignableFrom(String.class) ? (T) text : N.convert(text, targetClass);
        } else if (value instanceof final LocalDate localDate && isStartOfDayTarget(targetClass)) {
            // WHY: N.convert parses the driver LocalDate's date-only toString() as a date-time and throws DateTimeParseException, so a
            // date column could not be read into these targets, while a Date, Timestamp or Calendar target receives the start of that
            // day in the JVM default zone. The driver's LocalDate counts days since the epoch in the proleptic Gregorian calendar, as
            // java.time does, so the day is taken from that count (zone-free) rather than from its text.
            final java.time.LocalDate day = java.time.LocalDate.ofEpochDay(localDate.getDaysSinceEpoch());

            if (targetClass == java.time.LocalDateTime.class) {
                return (T) day.atStartOfDay();
            }

            final java.time.ZonedDateTime startOfDay = day.atStartOfDay(java.time.ZoneId.systemDefault());

            return (T) (targetClass == java.time.ZonedDateTime.class ? startOfDay
                    : targetClass == java.time.OffsetDateTime.class ? startOfDay.toOffsetDateTime() : startOfDay.toInstant());
        } else if (value instanceof final LocalDate localDate && isDateValueTarget(targetClass)) {
            // WHY: N.convert parses the driver LocalDate's toString(), which is not padded to four year digits ("1-01-01" for the
            // common 0001-01-01 sentinel, "999-03-01") and has no sign for a year after 9999, so a date column outside the years
            // 1000-9999 could not be read into a java.time.LocalDate (DateTimeParseException) or a Date, Timestamp or Calendar
            // (IllegalArgumentException), while the 4.x executor, which decodes a java.time.LocalDate, reads it. The day comes from
            // the epoch-day count, as above; a Date, Timestamp or Calendar target is then converted from that java.time.LocalDate,
            // as the 4.x executor converts its date (for the years 1000-9999 the same values N.convert gave).
            final java.time.LocalDate day = java.time.LocalDate.ofEpochDay(localDate.getDaysSinceEpoch());

            return targetClass == java.time.LocalDate.class ? (T) day : N.convert(day, targetClass);
        } else if (targetClass == java.time.OffsetTime.class && value instanceof final Date date) {
            // WHY: N.convert(Date, OffsetTime.class) fails ("Conversion returned java.lang.String"), so a timestamp column could not be
            // read into an OffsetTime although a LocalTime target receives its time of day in the JVM default zone; use that zone's
            // offset at the instant (as the 4.x executor reads a timestamp into an OffsetTime).
            final java.time.Instant instant = value instanceof final java.sql.Timestamp timestamp ? timestamp.toInstant()
                    : java.time.Instant.ofEpochMilli(date.getTime());

            return (T) java.time.OffsetTime.ofInstant(instant, java.time.ZoneId.systemDefault());
        }

        return N.convert(value, targetClass);
    }

    // Whether a byte[] blob read into targetClass is read by convertValue's ByteBuffer blob rules (as the same blob decoded as a
    // ByteBuffer is): a type a String is an instance of and a byte[] is not (String, CharSequence, Comparable, ...), or a
    // CharSequence class abacus builds from text (a StringBuilder or StringBuffer). Such a target receives the base64 text of the
    // bytes, except one the wrapped buffer is itself an instance of: a ByteBuffer is Comparable, so a Comparable target receives a
    // ByteBuffer of the bytes, not text. Same rule as the 4.x executor.
    private static boolean isBlobTextTarget(final Class<?> targetClass) {
        return isTextTarget(targetClass, EMPTY_BYTES);
    }

    private static final byte[] EMPTY_BYTES = {};

    // Whether value, a driver value that is not text (a blob's bytes, an inet's InetAddress, a timestamp's Date), is read into
    // targetClass as its text: a type a String is an instance of and value is not (String, CharSequence, and Comparable unless value
    // is one), or a CharSequence class abacus builds from text (a StringBuilder or StringBuffer). A target value already is (Object,
    // Serializable for an InetAddress or Date, Comparable for a Date) keeps the value. Same rule as the 4.x executor.
    private static boolean isTextTarget(final Class<?> targetClass, final Object value) {
        return !targetClass.isInstance(value)
                && (targetClass.isAssignableFrom(String.class) || (CharSequence.class.isAssignableFrom(targetClass) && N.typeOf(targetClass).isCharSequence()));
    }

    // Whether value is a CQL timestamp as the driver decodes it: a java.util.Date itself. A java.sql.Date, Time or Timestamp (a value
    // of the application's, or one a registered codec decoded) keeps the text N.convert gives its class.
    private static boolean isTimestampValue(final Object value) {
        return value != null && value.getClass() == Date.class;
    }

    // Whether cls is a text class a collection or map holding UDT or tuple values is read into as its CQL literal: String,
    // CharSequence, or a CharSequence class abacus builds from text (a StringBuilder or StringBuffer). Same rule as the 4.x executor.
    private static boolean isStructTextClass(final Class<?> cls) {
        return cls == CharSequence.class || isBlobTextClass(cls);
    }

    // The java.time date-time targets a CQL date (the driver's LocalDate) is read into as the start of that day.
    private static boolean isStartOfDayTarget(final Class<?> targetClass) {
        return targetClass == java.time.LocalDateTime.class || targetClass == java.time.Instant.class || targetClass == java.time.ZonedDateTime.class
                || targetClass == java.time.OffsetDateTime.class;
    }

    // The date targets a CQL date (the driver's LocalDate) is read into through its epoch day: a java.time.LocalDate, and a Date
    // (including java.sql.Date and Timestamp) or Calendar.
    private static boolean isDateValueTarget(final Class<?> targetClass) {
        return targetClass == java.time.LocalDate.class || Date.class.isAssignableFrom(targetClass) || java.util.Calendar.class.isAssignableFrom(targetClass);
    }

    /**
     * Returns whether {@code value} is a driver value that {@code N.convert}, and so {@code PropInfo.setPropValue}'s own
     * conversion, maps wrongly to {@code targetClass}, while {@link #convertValue(Object, Class)} maps (or rejects) it: a
     * {@code blob} value for any type it is not an instance of other than a collection (a type that a {@code String} is an instance
     * of, such as {@code CharSequence} or {@code Serializable}, and a {@code StringBuilder} or {@code StringBuffer} receive its base64
     * text, a wrapper class such as {@code Optional} holds the buffer; a type without a blob form, such as a number, date/time,
     * {@code UUID} or {@code Map}, is rejected), a {@code byte[]} (a blob a registered codec decoded) for a text type (see
     * {@link #isBlobTextTarget(Class)}; {@code N.convert} renders its array text, {@code "[65, 66]"}, where it is read as the same
     * blob decoded as a {@code ByteBuffer} is: its base64 text, or a buffer of its bytes for a {@code Comparable} target),
     * base64 text for a {@code ByteBuffer} ({@code N.convert} leaves the decoded buffer at its limit), an {@code inet} value or a
     * {@code timestamp} value (a {@code java.util.Date} itself) for a text type (see {@link #isTextTarget(Class, Object)};
     * {@code N.convert} renders {@code "/127.0.0.1"} and a timestamp without its milliseconds), a {@code date} value for a
     * {@code java.time} date-time, a
     * {@code java.time.LocalDate}, a {@code Date} or a {@code Calendar} (wrong only outside the years 1000-9999, but routed alike),
     * or a {@code timestamp} value for an {@code OffsetTime}.
     */
    private static boolean isMisconvertedDriverValue(final Object value, final Class<?> targetClass) {
        // A blob for a non-collection type it is not: setPropValue's N.convert read it from the empty text before the buffer's
        // position (null, a primitive default or an empty value); convertValue gives its base64 text (as a String, StringBuilder or
        // StringBuffer), a wrapper holding the converted blob, or rejects it.
        return (value instanceof ByteBuffer && !targetClass.isInstance(value) && !Collection.class.isAssignableFrom(targetClass))
                || (value instanceof byte[] && isBlobTextTarget(targetClass))
                || (value instanceof CharSequence && targetClass == ByteBuffer.class && isBlobTextClass(value.getClass()))
                || (value instanceof InetAddress && isTextTarget(targetClass, value)) || (isTimestampValue(value) && isTextTarget(targetClass, value))
                || (value instanceof LocalDate && (isStartOfDayTarget(targetClass) || isDateValueTarget(targetClass)))
                || (value instanceof Date && targetClass == java.time.OffsetTime.class);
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
    // u.OptionalLong, ...) is not: it is converted by convertValue like any other class (and a blob has no primitive form).
    private static boolean isObjectWrapperClass(final Class<?> cls) {
        return cls == java.util.Optional.class || cls == Optional.class || cls == Nullable.class || cls == com.landawn.abacus.util.Holder.class;
    }

    // The declared type of the property that getter reads on beanClass (extractData, which uses it for a parameterized container,
    // object-array or Optional-like property): the property's type as toEntity converts it (PropInfo.type) when that is of the
    // getter's class, else the getter's generic return type.
    // WHY: the getter's generic return type alone kept the type variable of a generic superclass (Optional<T> on a class
    // extending Base<String>) and has no element type for a raw Optional getter of an Optional<String> field, so the Dataset held an
    // Optional of the buffer where toEntity holds the Optional<String> of its base64 text. Same rule as the 4.x executor.
    private static Type<?> resolvedPropType(final Class<?> beanClass, final Method getter) {
        final PropInfo propInfo = ParserUtil.getBeanInfo(beanClass).getPropInfo(Beans.getPropNameByMethod(getter));

        return propInfo != null && propInfo.clazz == getter.getReturnType() ? propInfo.type
                : com.landawn.abacus.type.TypeFactory.getType(getter.getGenericReturnType());
    }

    /**
     * Returns {@code value} wrapped in {@code wrapperClass} ({@code java.util.Optional}, abacus {@code Optional} or
     * {@code Nullable}, or {@code Holder}), converting {@code value} to {@code elementType} via
     * {@link #toElementValue(Type, Object, DataType)} when {@code elementType} is non-null.
     * @throws IllegalArgumentException if {@code value} is a blob and {@code elementType} has no blob form (an {@code Optional<Long>})
     * @throws RuntimeException if {@code value} cannot be converted to {@code elementType}
     */
    private static Object toWrapperValue(final Class<?> wrapperClass, final Type<?> elementType, final Object value, final DataType cqlType)
            throws IllegalArgumentException, RuntimeException {
        final Object element = elementType == null ? value : toElementValue(elementType, value, cqlType);

        if (wrapperClass == java.util.Optional.class) {
            return java.util.Optional.ofNullable(element);
        } else if (wrapperClass == Optional.class) {
            return Optional.ofNullable(element);
        } else if (wrapperClass == Nullable.class) {
            return Nullable.of(element);
        }

        return com.landawn.abacus.util.Holder.of(element);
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
        Class<?> c = cls;

        while (c.isArray()) {
            c = c.getComponentType();
        }

        if (c.isPrimitive()) {
            return true;
        }

        final Module module = c.getModule();

        if (module.isNamed() && module.getLayer() == ModuleLayer.boot() && (module.getName().startsWith("java.") || module.getName().startsWith("jdk."))) {
            return true;
        }

        final String packageName = c.getPackageName();

        return packageName.startsWith("java.") || packageName.startsWith("javax.") || packageName.startsWith("com.landawn.abacus.");
    }

    // Whether abacus converts a value to targetClass with one of its own Type implementations (package com.landawn.abacus.type), not
    // with a Type class the application registered (TypeFactory.registerType), whose valueOf(Object) may accept the value as it is.
    // The Type that registerType builds from to/from-string functions is an anonymous class of TypeFactory, which converts a value
    // from its text only (AbstractType.valueOf(Object)), so it counts as an abacus one.
    private static boolean isBuiltinType(final Class<?> targetClass) {
        return N.typeOf(targetClass).getClass().getName().startsWith("com.landawn.abacus.type.");
    }

    // A copy of the buffer's remaining bytes (a blob's content); the buffer's position, limit and mark are unchanged.
    private static byte[] remainingBytes(final ByteBuffer byteBuffer) {
        final ByteBuffer duplicate = byteBuffer.duplicate();
        final byte[] bytes = new byte[duplicate.remaining()];
        duplicate.get(bytes);

        return bytes;
    }

    /**
     * Converts a bind value that the column's codec does not accept to the column's Java type {@code javaClazz}, as
     * {@link #prepareStatement(String, Object...)} binds it; a value wrapper is unwrapped first (see
     * {@link #toParameterValue(Object, Class, DataType, ColumnDefinitions, Map, int)}). For a {@code blob} (or custom-type) column,
     * text (a {@code String}, {@code StringBuilder} or {@code StringBuffer}; see {@link #isBlobTextClass(Class)}) is base64-decoded
     * into a buffer positioned at 0, a {@code byte[]} is wrapped, any other value of a JDK or abacus class for such a column is returned
     * unchanged (the driver rejects it), and a value of an application class is converted (a converter registered for its class with
     * {@code N.registerConverter} applies), but returned unchanged when the conversion yields a buffer with bytes before its position
     * and none after it, which has no content to bind ({@code N.convert}'s base64 decoding of the value's text without a converter; a
     * converter's empty buffer, at position 0, is returned as an empty blob). Any other
     * value is converted by {@link #convertValue(Object, Class)} (a {@code byte[]} or a {@code java.util.Date} for a text column by
     * {@code N.convert}, whose text they keep: the array's text, the date to the second); a value that conversion rejects with
     * {@link ClassCastException},
     * {@link IllegalArgumentException}, {@link ParsingException} or {@link java.time.DateTimeException} is returned unchanged, so
     * the driver reports it (a {@link CodecNotFoundException}); empty text converts to {@code null} for a {@code timestamp} or
     * {@code time} column (bound as {@code NULL}), as a {@code timestamp} UDT field sets it (see
     * {@link #setUdtField(UDTValue, int, DataType, Object, boolean)}). A conversion that would change a number is rejected instead of bound: a number with a
     * fractional part (see {@link #isLossyNumberConversion(Object, Object)}) for an integer column ({@code tinyint},
     * {@code smallint}, {@code int}, {@code bigint}, {@code varint} or {@code counter}, and a {@code time} column, whose Java type
     * here is a {@code Long} of nanoseconds), a finite number beyond the range of a {@code float} or {@code double} column, and a
     * number for a {@code timestamp} column (epoch milliseconds) that is not a whole number within the {@code long} range (see
     * {@link #isLossyEpochMillis(Object, long)}), as a {@code timestamp} UDT field rejects it.
     *
     * @throws IllegalArgumentException if the conversion would change a number as described above, or text bound to a {@code blob}
     *         column is not valid base64; the message names the parameter, the value or problem, and the column's CQL type
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for an integer
     *         or {@code decimal} column
     * @throws RuntimeException if the conversion fails otherwise
     */
    private static Object toBindValue(final Object value, final Class<?> javaClazz, final DataType colType, final ColumnDefinitions variables,
            final Map<Integer, String> namedParameters, final int index) throws IllegalArgumentException, ArithmeticException, RuntimeException {
        if (javaClazz == ByteBuffer.class && value instanceof final CharSequence chars && isBlobTextClass(value.getClass())) {
            // WHY: N.convert(String, ByteBuffer.class) base64-decodes the text but returns the buffer positioned at its limit, so the
            // driver bound an EMPTY blob; and text that is not base64 failed inside that conversion, was bound unchanged and surfaced
            // only as the driver's CodecNotFoundException. Decode into a buffer positioned at 0 (the text form a blob read into a
            // String has, see convertValue), and reject invalid text here, outside the keep-the-original fallback below. A
            // StringBuilder or StringBuffer is text the same way: a blob reads into one as its base64 text, so it binds back.
            final String text = chars.toString();

            try {
                return ByteBuffer.wrap(Strings.base64Decode(text));
            } catch (final IllegalArgumentException e) {
                throw new IllegalArgumentException("Cannot bind text to " + describeParameter(variables, namedParameters, index) + " of CQL type " + colType
                        + ": the text is not valid base64 (" + e.getMessage() + ")", e);
            }
        } else if (javaClazz == ByteBuffer.class && !(value instanceof byte[]) && isBuiltinClass(value.getClass())) {
            // WHY (2026-10-27): N.convert(value, ByteBuffer.class) base64-decodes the value's text (String.valueOf) into a buffer
            // positioned at its limit, so a value whose text happens to be base64 (Boolean true, the Integer 1234) was bound as an
            // EMPTY blob, while one whose text is not (Boolean false, the Integer 5) was kept and rejected by the driver. Of the
            // built-in classes only a byte[] (wrapped by convertValue) and text (decoded above) have a blob form: bind any other
            // one unchanged, so the driver rejects it (CodecNotFoundException). A value of an application class still goes through
            // convertValue: abacus applies a converter registered for its class (N.registerConverter, which refuses built-in classes)
            // before that text conversion. Same rule as the 4.x executor.
            return value;
        }

        final Object converted;

        try {
            // WHY: convertValue reads a byte[] (a blob a registered codec decoded) into text as its base64; a byte[] bound to a
            // text column is no blob and keeps N.convert's text, as before, which a text column read into a byte[] parses back.
            // WHY: likewise convertValue reads a timestamp's Date into text with its milliseconds; a Date bound to a text column
            // keeps the text N.convert gives it (to the second), the form already stored by earlier versions (and by the 4.x
            // executor), which rows keyed or compared by that text depend on.
            converted = (value instanceof byte[] || isTimestampValue(value)) && javaClazz == String.class ? N.convert(value, javaClazz)
                    : convertValue(value, javaClazz);
        } catch (final ClassCastException | IllegalArgumentException | ParsingException | java.time.DateTimeException e) {
            // Type conversion failed, keep original value. ParsingException: N.convert reads a value bound to a map column as JSON
            // text, and text that is not a JSON object (for example "abc") fails with it, not with IllegalArgumentException.
            // WHY: DateTimeException (DateTimeParseException) too, as a timestamp UDT field (setUdtField) and the 4.x executor
            // (where "abc" bound to a timestamp column failed with it) keep such a value for the driver's CodecNotFoundException.
            // Defensive here: no value found makes convertValue throw it for a driver 3 column's Java type (Date, Long,
            // the driver's LocalDate, String, ...: java.time extremes, invalid date/time text), as N.convert reports such failures
            // with IllegalArgumentException or ParsingException; the catch keeps a future one on the documented path.
            if (logger.isDebugEnabled()) {
                logger.debug("Failed to convert parameter at index {} from {} to {}; keeping original value", index, value.getClass().getName(),
                        javaClazz.getName(), e);
            }

            return value;
        }

        if (javaClazz == ByteBuffer.class && converted instanceof final ByteBuffer buffer && buffer.position() > 0 && !buffer.hasRemaining()) {
            // WHY: an application value without a registered converter reaches N.convert's text conversion, which
            // base64-decodes its text into a buffer positioned at its limit (no remaining bytes), so a driver Duration "1mo2d3ns", a
            // Guava UnsignedLong or a BSON ObjectId was bound as an EMPTY blob. A buffer with bytes before its position and none after it
            // has no blob content the driver would write (a converter's unflipped buffer looks the same): bind the value unchanged, so
            // the driver rejects it (CodecNotFoundException) as it does a JDK value without a blob form. Same rule as the 4.x executor.
            return value;
        }

        // WHY: N.convert truncates a fractional number for an integer type (1.5 -> 1) and turns a finite number beyond the float or
        // double range into Infinity, so a value other than the one bound was silently stored (the driver's own codecs reject the
        // original value). Thrown here, outside the catch above, so the bind fails with this message rather than the original value
        // being bound and rejected as a CodecNotFoundException. Same rule as the 4.x executor.
        // WHY: the same for a number bound to a timestamp column (javaClazz Date, epoch milliseconds), which N.convert reads
        // through longValue(): 1.5 was bound as 1 ms, NaN as the epoch, a double beyond the long range (or Infinity) as
        // Long.MIN/MAX_VALUE ms and a huge BigInteger or BigDecimal wrapped around. A timestamp UDT field (setUdtField) rejects the
        // same numbers. Same rule as the 4.x executor.
        if (isLossyNumberConversion(value, converted)
                || (javaClazz == Date.class && converted instanceof final Date date && isLossyEpochMillis(value, date.getTime()))) {
            throw new IllegalArgumentException(
                    "Cannot bind " + valueClassName(value) + " value " + value + " to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                            + colType + " without changing it: it would be bound as " + converted);
        }

        return converted;
    }

    /**
     * Returns whether {@code source}, converted to a {@code Date} of {@code epochMilli} epoch milliseconds, is a number that is
     * not that many milliseconds: one with a fractional part, a {@code NaN} or infinite one, or one beyond the {@code long} range
     * (which {@code N.convert} saturates or, for a {@code BigInteger} or {@code BigDecimal}, wraps around). A non-number source is
     * never lossy, nor is an integral {@code long}-ranged one ({@code Long}, {@code Integer}, {@code AtomicLong}, {@code MutableInt},
     * ...), including {@code Long.MIN_VALUE} and {@code Long.MAX_VALUE}. Same rule as the 4.x executor.
     */
    private static boolean isLossyEpochMillis(final Object source, final long epochMilli) {
        if (!(source instanceof final Number number)) {
            return false;
        } else if (isExactLongNumber(number)) {
            // WHY: comparing through doubleValue() rounded Long.MAX_VALUE (and every long within 512 of it) to 2^63, which the
            // saturation check below rejects, so a Long.MAX_VALUE sentinel timestamp failed (a column with IllegalArgumentException,
            // a UDT field with CodecNotFoundException) although it is an exact epoch-milli value, which earlier versions bound.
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
     * its exact value. Any other {@code Number} type may be fractional (an abacus {@code Fraction}, a {@code MutableDouble}). Same
     * list as the 4.x executor.
     */
    private static boolean isExactLongNumber(final Number number) {
        return number instanceof Long || number instanceof Integer || number instanceof Short || number instanceof Byte || number instanceof AtomicInteger
                || number instanceof AtomicLong || number instanceof LongAdder || number instanceof LongAccumulator || number instanceof MutableLong
                || number instanceof MutableInt || number instanceof MutableShort || number instanceof MutableByte;
    }

    /**
     * Returns whether converting the bind value {@code source} produced a different number {@code converted}: a number with a
     * fractional part (a {@code Double}, {@code Float}, {@code BigDecimal}, or another {@link Number} such as an abacus
     * {@code Fraction} or {@code MutableDouble}) converted to an integer type (which includes the {@code Long} nanoseconds of a
     * {@code time} column), or a finite number converted to an infinite {@code Float} or {@code Double}. (A non-finite value, or a
     * value out of the integer type's range, already makes {@code N.convert} throw {@link ArithmeticException}; rounding to the
     * nearest {@code float}/{@code double} is not a change.)
     */
    private static boolean isLossyNumberConversion(final Object source, final Object converted) {
        if (!(source instanceof final Number number)) {
            return false;
        }

        // WHY: the first version tested only Double/Float/BigDecimal sources. N.convert truncates any Number through
        // intValue()/longValue(), so a Fraction 3/2 or MutableDouble 1.5 was still bound as 1 (also as the nanoseconds of a time
        // column); and it took every other Number for finite, so an infinite MutableDouble/MutableFloat/DoubleAdder bound to a float
        // or double column (which stays Infinity) was rejected "without changing it: it would be bound as Infinity". Only BigDecimal
        // and BigInteger values are finite whatever their double value (which overflows to Infinity for a huge value); any other
        // number is as finite as its double value, and an integral one (Long, AtomicLong, MutableInt, ...) always has an integral
        // double value. Same rule as the 4.x executor.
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
        String name = namedParameters == null ? null : namedParameters.get(index);

        if (Strings.isEmpty(name)) {
            name = variables.getName(index);
        }

        return Strings.isEmpty(name) ? "parameter at index " + index : "parameter '" + name + "' (index " + index + ")";
    }

    /**
     * Converts a driver-decoded value for {@link PropInfo#setPropValue(Object, Object)} where that method's own conversion
     * (through {@code N.convert}) fails: a BLOB {@link ByteBuffer} for a {@code byte[]} property (it would become {@code null}), a
     * {@code byte[]} (a blob a registered codec decoded to {@code byte[]}: a custom type's codec, or the elements of a collection codec;
     * the driver decodes a {@code blob} column or field itself, as a {@code ByteBuffer}) for a {@code ByteBuffer} property (it would be an exhausted
     * buffer) and the values {@link #isMisconvertedDriverValue} lists. Any other value, and a {@code ByteBuffer} for a collection
     * property, is returned unchanged.
     * @throws IllegalArgumentException if {@code value} is a {@code ByteBuffer} and {@code propClass} has no blob form (see
     *         {@link #convertValue(Object, Class)})
     * @throws RuntimeException if {@code value} cannot be converted to {@code propClass}
     */
    private static Object toPropValue(final Class<?> propClass, final Object value) throws RuntimeException {
        // WHY: N.convert(byte[], ByteBuffer.class) writes the bytes into a new buffer without rewinding it (position = limit), so
        // toEntity stored a buffer with nothing remaining where extractData (convertValue: ByteBuffer.wrap) holds the readable bytes.
        return (propClass == byte[].class && value instanceof ByteBuffer) || (propClass == ByteBuffer.class && value instanceof byte[])
                || isMisconvertedDriverValue(value, propClass) ? convertValue(value, propClass) : value;
    }

    /**
     * Converts the driver-decoded value of column {@code index} for {@code propInfo}, as {@link PropInfo#setPropValue(Object, Object)}
     * then stores it. A UDT or tuple value that is not already of the property's class is converted by
     * {@link #toElementValue(Type, Object, DataType)} (see {@link #toStructValue(Type, Object)}). Any non-null value for an
     * {@code Optional}, {@code Nullable} or {@code Holder} property that is not already an
     * instance of the property's class becomes that wrapper of the value converted to the declared element type (see
     * {@link #toWrapperValue(Class, Type, Object, DataType)}); this check runs before the collection branch, so a {@code list} column
     * for a {@code Holder<List<Long>>} property becomes a {@code Holder} of the converted list. A {@code ByteBuffer} (a blob) for a
     * collection property becomes that collection of the single blob, converted to the declared element type (see
     * {@link #toElementValue(Type, Object, DataType)}), and so does any other single value except text, a UDT or a tuple value for a
     * parameterized collection or an object-array property (a {@code time} column for a {@code LocalTime[]}), except an array other
     * than {@code byte[]}: that is converted element by element as a driver collection is (an {@code int[]} into a
     * {@code List<Integer>} is {@code [1, 2]}) unless the property's element type is that array's type (an {@code int[]} into a
     * {@code List<int[]>} is its one element), while a {@code byte[]} is always the one element; any other collection
     * or map is converted by {@link #toContainerPropValue(PropInfo, Object, DataType)}, and any other value by
     * {@code timeOfDayValue} and then {@link #toPropValue(Class, Object)}.
     * @throws RuntimeException if {@code value}, or one of its elements, cannot be converted to the property's (element) type
     */
    private static Object toPropValue(final PropInfo propInfo, final Object value, final ColumnDefinitions columnDefinitions, final int index)
            throws RuntimeException {
        if (value == null) {
            return null;
        }

        if ((value instanceof UDTValue || value instanceof TupleValue) && !propInfo.clazz.isInstance(value)) {
            // WHY: a UDT or tuple value gets the struct rules (toStructValue), on this path and the Dataset path alike:
            // PropInfo.setPropValue's N.convert parsed its CQL text, which no Map<String, Object>[] or tuple target survives.
            return toElementValue(propInfo.type, value, columnDefinitions.getType(index));
        }

        if (value instanceof ByteBuffer && propInfo.type.isCollection()) {
            return toElementValue(propInfo.type, value, null);
        }

        if (isObjectWrapperClass(propInfo.clazz)) {
            // WHY: route every non-null value for an Optional/Nullable/Holder property through toWrapperValue so temporal, time,
            // inet, blob and container driver values convert to the wrapper's declared element type instead of failing inside
            // PropInfo.setPropValue's raw N.convert or being misread by it (a time column's Long nanoseconds into Optional<LocalTime>
            // were read as epoch milliseconds, and extractData kept the raw Optional of the Long). Same rule as the 4.x executor.
            return propInfo.clazz.isInstance(value) ? value
                    : toWrapperValue(propInfo.clazz, propInfo.type.elementType(), value, columnDefinitions.getType(index));
        }

        if (isSingleElementOf(propInfo.type, value) || isArrayContainerOf(propInfo.type, value)) {
            // WHY: PropInfo.setPropValue's N.convert read a time column's Long nanoseconds into a LocalTime[] as epoch
            // milliseconds and failed (ParsingException) for a timestamp's Date into a LocalDateTime[]; the one element now gets the
            // conversion a scalar property of the element type gets, as the Dataset path does (toElementValue). An array (not byte[])
            // is converted as the collection of its elements (see isArrayContainerOf).
            return toElementValue(propInfo.type, value, columnDefinitions.getType(index));
        }

        if (isTextForByteBuffers(propInfo, value)) {
            // Text for a collection or array of ByteBuffers: parsed as the container's text form, its buffers decoded positioned at
            // 0 (see toElementValue).
            return toElementValue(propInfo.type, value, null);
        }

        return value instanceof Collection || value instanceof Map ? toContainerPropValue(propInfo, value, columnDefinitions.getType(index))
                : toPropValue(propInfo.clazz, timeOfDayValue(value, propInfo.clazz, columnDefinitions, index));
    }

    // Whether value is text for a property declared as a collection, array or other container of ByteBuffers (not a ByteBuffer
    // property itself, which toPropValue(Class, Object) converts).
    private static boolean isTextForByteBuffers(final PropInfo propInfo, final Object value) {
        return value instanceof CharSequence && !ByteBuffer.class.equals(propInfo.clazz) && !propInfo.clazz.isInstance(value)
                && holdsByteBufferType(propInfo.type);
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
     * Same rule as the 4.x executor.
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
    // type; shadowFailure if that conversion does not fail. Same rule as the 4.x executor.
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
    // own name. Same rule as the 4.x executor.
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
    // ByteBuffer is taken from shadow as it is. Same rule as the 4.x executor.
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

            return content == null || content == NOT_A_WRAPPER ? shadow
                    : toWrapperValue(cls, null, fromTextShadow(type.elementType(), content, depth + 1), null);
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
                result = set && cls.isAssignableFrom(java.util.LinkedHashSet.class) ? new java.util.LinkedHashSet<>()
                        : N.newCollection((Class) (set ? cls : collection.getClass()), collection.size());
            } catch (final RuntimeException e) {
                result = set || collection instanceof Set ? new java.util.LinkedHashSet<>() : new ArrayList<>(collection.size());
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

    // value, a driver-decoded collection or map of CQL type cqlType (null when unknown) about to be converted to text, with each
    // element, key and value in it (at any collection depth) that N.convert does not write as its text replaced by its text, as an
    // element of a List<String> (a value of a Map<String, String>) target of the same column holds it (toElementValue): a blob (a
    // ByteBuffer, or a byte[] a registered codec decoded) its base64 text, an inet its address text, a timestamp its ISO-8601
    // text, a time (the Long nanoseconds of a time position of cqlType) its LocalTime's text, a date, duration or uuid its text.
    // Text, other numbers and booleans are kept (N.convert writes them as their text: a list<int> reads as "[1, 2]"), and so is a
    // bean a registered codec decoded (written as its JSON object, as before); an array other than a byte[] (a collection a
    // registered codec decoded) is walked as a collection. A copy (an ArrayList, also for an array, a LinkedHashSet for a Set, a
    // LinkedHashMap, in the driver's order), or value itself when nothing in it changes. Same rule as the 4.x executor.
    // WHY: the text conversion of a list<blob> read into a String target or property rendered each buffer by N.convert, which
    // encodes only the bytes before the buffer's position (the frame the driver's buffer is a slice of, not the blob); that of a
    // list<time> its nanosecond counts ("[3723000000000]") where the 4.x executor gives the times' text; that of a list of inet,
    // date or duration values failed the row (ParsingException), and that of a list<timestamp> held epoch milliseconds
    // ([1577934245678]), where a List<String> target holds each element's text.
    private static Object textElements(final Object value, final DataType cqlType) {
        if (value == null || value instanceof CharSequence || value instanceof Boolean
                || (value instanceof Number && !(value instanceof Long && cqlType != null && cqlType.getName() == DataType.Name.TIME))) {
            return value;
        } else if (value instanceof final ByteBuffer byteBuffer) {
            return Strings.base64Encode(remainingBytes(byteBuffer));
        } else if (value instanceof final byte[] bytes) {
            return Strings.base64Encode(bytes);
        } else if (value instanceof final Collection<?> collection) {
            final DataType elementType = typeArgument(cqlType, 0);
            final List<Object> converted = new ArrayList<>(collection.size());
            boolean changed = false;

            for (final Object element : collection) {
                final Object textElement = textElements(element, elementType);
                changed |= textElement != element;
                converted.add(textElement);
            }

            return !changed ? value : value instanceof Set ? new java.util.LinkedHashSet<>(converted) : converted;
        } else if (value instanceof final Map<?, ?> map) {
            final DataType keyType = typeArgument(cqlType, 0);
            final DataType entryValueType = typeArgument(cqlType, 1);
            final Map<Object, Object> converted = N.newLinkedHashMap(map.size());
            boolean changed = false;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object textKey = textElements(entry.getKey(), keyType);
                final Object textValue = textElements(entry.getValue(), entryValueType);
                changed |= textKey != entry.getKey() || textValue != entry.getValue();
                converted.put(textKey, textValue);
            }

            return changed ? converted : value;
        } else if (value.getClass().isArray()) {
            // WHY: an array other than a blob's byte[] is the collection a registered codec decoded (an int[], double[] or
            // String[] for a list); as an element's text it was the text of the array, quoted ("[\"[1, 2]\"]" where the same
            // column without that codec reads as [[1, 2]]). Its elements take these rules, and it is written as N.convert writes an
            // array (as a list): the text does not depend on the codec. Same rule as the 4.x executor.
            final DataType elementType = typeArgument(cqlType, 0);
            final int length = java.lang.reflect.Array.getLength(value);
            final List<Object> converted = new ArrayList<>(length);
            boolean changed = false;

            for (int i = 0; i < length; i++) {
                final Object element = java.lang.reflect.Array.get(value, i);
                final Object textElement = textElements(element, elementType);
                changed |= textElement != element;
                converted.add(textElement);
            }

            return changed ? converted : value;
        } else if (isStructBeanClass(value.getClass())) {
            return value;
        }

        return toElementValue(STRING_TYPE, value, cqlType);
    }

    private static final Type<String> STRING_TYPE = N.typeOf(String.class);

    /**
     * Converts a driver-decoded value of CQL type {@code cqlType} (or {@code null} if unknown) for {@code propInfo}, as
     * {@link #toPropValue(PropInfo, Object, ColumnDefinitions, int)} converts a column value, for a value that has no column
     * position: a UDT field read into a bean property. A UDT or tuple value is converted as for a column. Any non-null value for an
     * {@code Optional}, {@code Nullable} or
     * {@code Holder} property becomes that wrapper of the value converted to the declared element type (checked before the
     * collection branch), a blob for a collection property becomes that collection of the single blob (and so does any other single
     * value except text, a UDT or a tuple value for a parameterized collection or an object-array property, and except an array
     * other than {@code byte[]}, which is converted element by element unless the element type is that array's type, as for a
     * column), a collection or map is
     * converted by {@link #toContainerPropValue(PropInfo, Object, DataType)}, and any other value by {@code timeOfDayValue} and then
     * {@link #toPropValue(Class, Object)}.
     * @throws RuntimeException if {@code value}, or one of its elements, cannot be converted to the property's (element) type
     */
    private static Object toPropValue(final PropInfo propInfo, final Object value, final DataType cqlType) throws RuntimeException {
        if (value == null) {
            return null;
        }

        if ((value instanceof UDTValue || value instanceof TupleValue) && !propInfo.clazz.isInstance(value)) {
            // WHY: a nested UDT or tuple field gets the struct rules, as a column does (see the overload above).
            return toElementValue(propInfo.type, value, cqlType);
        }

        if (value instanceof ByteBuffer && propInfo.type.isCollection()) {
            return toElementValue(propInfo.type, value, null);
        }

        if (isObjectWrapperClass(propInfo.clazz)) {
            // WHY: as for a column (see the overload above), every non-null UDT field value for an Optional/Nullable/Holder property
            // converts to the wrapper's declared element type: a timestamp field into Optional<LocalDateTime> threw
            // DateTimeParseException inside PropInfo.setPropValue's raw N.convert, and a time field's Long nanoseconds into
            // Optional<LocalTime> were read as epoch milliseconds. Same rule as the 4.x executor.
            return propInfo.clazz.isInstance(value) ? value : toWrapperValue(propInfo.clazz, propInfo.type.elementType(), value, cqlType);
        }

        if (isSingleElementOf(propInfo.type, value) || isArrayContainerOf(propInfo.type, value)) {
            // WHY: as for a column (see the overload above): a time field into a LocalTime[] property, a timestamp field into a
            // LocalDateTime[] one. An array (not byte[]) is converted as the collection of its elements (see isArrayContainerOf).
            return toElementValue(propInfo.type, value, cqlType);
        }

        if (isTextForByteBuffers(propInfo, value)) {
            // As for a column (see the overload above).
            return toElementValue(propInfo.type, value, null);
        }

        return value instanceof Collection || value instanceof Map ? toContainerPropValue(propInfo, value, cqlType)
                : toPropValue(propInfo.clazz, timeOfDayValue(value, propInfo.clazz, cqlType));
    }

    /**
     * Converts a driver-decoded collection or map of CQL type {@code cqlType} (or {@code null} if unknown) for a property declared as
     * a parameterized collection or map, or as an object array: its elements (keys and values) are converted to the declared element
     * types (see {@link #toContainerValue(Type, Object, DataType)}). The driver's container is returned when every element already
     * fits; otherwise the converted one, as the property's class.
     * @throws RuntimeException if an element cannot be converted to its declared type
     */
    private static Object toContainerPropValue(final PropInfo propInfo, final Object value, final DataType cqlType) throws RuntimeException {
        // WHY: PropInfo.setPropValue stores a driver collection or map as is when the property's raw class accepts it (a List
        // property, an ArrayList), so a List<byte[]> or List<String> property of a list<blob> column held ByteBuffers, a
        // List<LocalDateTime> of a list<timestamp> held Dates, a Set<String> of a set<inet> held InetAddresses and a
        // List<java.time.LocalDate> of a list<date> held driver LocalDates: heap pollution that failed with ClassCastException where
        // the elements were used. The elements now get the conversions a top-level value of the element type gets (including a
        // time element's nanoseconds, from the CQL element type). A container whose elements all fit is stored as before (no copy).
        // Same rule as the 4.x executor.
        if (isStructTextClass(propInfo.clazz) || isMapAsOneElementOf(propInfo.type, value)) {
            // A collection or map for a text property: its text by the rules of toElementValue (the CQL literal of one that holds
            // UDT or tuple values, else the text of its elements' texts: see textElements); a map for a collection or array of
            // text or of maps: that container of the one element, the map converted (see isMapAsOneElementOf).
            return toElementValue(propInfo.type, value, cqlType);
        }

        final Object converted = toContainerValue(propInfo.type, value, cqlType);

        if (converted != value) {
            return propInfo.clazz.isInstance(converted) ? converted : N.convert(converted, propInfo.type);
        }

        return value;
    }

    /**
     * Converts the elements of a driver-decoded collection (for a collection or object-array {@code type}) or the keys and values of
     * a map (for a map {@code type}) to the element types {@code type} declares, by {@link #toElementValue(Type, Object, DataType)},
     * with the element CQL types of {@code cqlType}. Returns {@code value} itself when every element already fits (or {@code type}
     * declares no element types); otherwise a new {@link ArrayList} (a {@link java.util.LinkedHashSet} for a set type, or a
     * {@code Set} value of a type that a {@code LinkedHashSet} satisfies) or {@link java.util.LinkedHashMap} of the converted
     * elements, in the driver's iteration order, which the caller converts to the declared container class if it is not one already.
     * @throws RuntimeException if an element cannot be converted to its declared type
     */
    private static Object toContainerValue(final Type<?> type, final Object value, final DataType cqlType) throws RuntimeException {
        if (value instanceof final Collection<?> collection && (type.isCollection() || type.isObjectArray())) {
            final Type<?> elementType = type.elementType();

            if (elementType == null) {
                return value;
            }

            final DataType elementCqlType = typeArgument(cqlType, 0);
            List<Object> converted = null;
            int index = 0;

            for (final Object element : collection) {
                final Object elementValue = toElementValue(elementType, element, elementCqlType);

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

            return type.isSet() || (collection instanceof Set && type.javaType().isAssignableFrom(java.util.LinkedHashSet.class))
                    ? new java.util.LinkedHashSet<>(converted)
                    : converted;
        } else if (value instanceof final Map<?, ?> map && type.isMap()) {
            final List<Type<?>> parameterTypes = type.parameterTypes();

            if (parameterTypes.size() != 2) {
                return value;
            }

            final Type<?> keyType = parameterTypes.get(0);
            final Type<?> valueType = parameterTypes.get(1);
            final DataType keyCqlType = typeArgument(cqlType, 0);
            final DataType valueCqlType = typeArgument(cqlType, 1);
            Map<Object, Object> converted = null;
            int index = 0;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object key = toElementValue(keyType, entry.getKey(), keyCqlType);
                final Object entryValue = toElementValue(valueType, entry.getValue(), valueCqlType);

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

    // The CQL type argument at position i of a collection type (a list or set element type, a map key or value type), or null.
    private static DataType typeArgument(final DataType cqlType, final int i) {
        final List<DataType> typeArguments = cqlType == null ? null : cqlType.getTypeArguments();

        return typeArguments != null && typeArguments.size() > i ? typeArguments.get(i) : null;
    }

    /**
     * Converts one element (or map key or value) of CQL type {@code cqlType} (or {@code null} if unknown) of a driver-decoded
     * collection or map to {@code type}, as a top-level column value of that type is converted ({@code timeOfDayValue}, then
     * {@link #convertValue(Object, Class)}): for example a {@code blob} to {@code byte[]} or base64 text, a {@code timestamp} to a
     * {@code LocalDateTime} in the JVM default zone, an {@code inet} to its address text, a {@code time} to a {@code LocalTime}. Any
     * non-null value for an {@code Optional}, {@code Nullable} or {@code Holder} {@code type} that is not already an instance of it
     * becomes that wrapper of the value converted to the declared element type (see
     * {@link #toWrapperValue(Class, Type, Object, DataType)}); this check runs before the collection branch, so a list for a
     * {@code Holder<List<Long>>} becomes a {@code Holder} of the converted list. A nested collection or map, and an array other than
     * {@code byte[]} for a parameterized collection or an object-array {@code type}, is converted element by
     * element ({@link #toContainerValue(Type, Object, DataType)}) and then to {@code type}'s container class (for example a
     * {@code String[]}) if it is not one already; a single value other than text for a parameterized collection or an object-array
     * {@code type} becomes that container of the value converted to the element type, as above (a {@code time} for a
     * {@code LocalTime[]} is its time of day, a {@code timestamp} for a {@code List<LocalDateTime>} its date-time in the JVM default
     * zone); text, and a single value for a map or other parameterized {@code type}, is converted by {@code N.convert} to that type,
     * type arguments included, except a blob, which for a collection type becomes that collection of the blob converted to the
     * element type and is otherwise converted by {@link #convertValue(Object, Class)}.
     * Returns {@code value} itself when it
     * already is a {@code type} (a nested container: when its elements also fit), and keeps a {@code null}; a UDT or tuple value of
     * another type is converted by {@link #toStructValue(Type, Object)}, and a collection or map holding driver UDT or tuple values
     * for a text {@code type} ({@code String}, {@code CharSequence}, {@code StringBuilder}, {@code StringBuffer}) is its CQL literal
     * (see {@link #structLiteral(Object, DataType)}). A map for a collection or array of text ({@code List<String>},
     * {@code String[]}, also inside an {@code Optional}-like wrapper) is that container of the one element, the map's text as a
     * text target holds it, and for a collection or array of maps that container of the one element, the map converted to the
     * element type (see {@link #isMapAsOneElementOf(Type, Object)}). Text converted to a collection or array
     * {@code type} holding {@code ByteBuffer}s has those buffers, decoded from base64, positioned at 0.
     * @throws RuntimeException if {@code value} cannot be converted to {@code type}
     */
    private static Object toElementValue(final Type<?> type, final Object value, final DataType cqlType) throws RuntimeException {
        if (value == null) {
            return null;
        }

        final Class<?> cls = type.javaType();

        if (isObjectWrapperClass(cls)) {
            return cls.isInstance(value) ? value : toWrapperValue(cls, type.elementType(), value, cqlType);
        }

        if (isMapAsOneElementOf(type, value)) {
            // WHY: a map (a map column, UDT field or element) read into a collection or array of text (List<String>, String[],
            // Optional<List<String>>, a Map<String, List<String>> field map's value) reached N.convert, which holds the map as the
            // one element in its JSON text without the text rules of a String target: a blob value as the base64 of the frame
            // bytes before the buffer, a time as its nanoseconds, a timestamp as epoch milliseconds, a date or inet failing the row
            // (ParsingException). The one element is the map's text as a text target of the same column holds it ({"k": "QUI="},
            // {"k": "07:08:09"}). Same rule as the 4.x executor.
            // WHY: and a map read into a collection or array of maps (List<Map<String, String>>) held the one element N.convert made
            // of it, without the rules of a map property (a blob value as the frame bytes, a timestamp to the second); it is the
            // map as such a property holds it.
            final List<Object> single = new ArrayList<>(1);
            single.add(toElementValue(type.elementType(), value, cqlType));

            return cls.isInstance(single) ? single : N.convert(single, type);
        }

        if (value instanceof Collection || value instanceof Map) {
            if (isStructTextClass(cls) && holdsStructLiteral(value, cqlType)) {
                // WHY: a list, set or map of driver UDT or tuple values for a text type (a String, CharSequence or StringBuilder
                // property, the content of an Optional<String>, an element of a List<String>, extractData's column) reached
                // N.convert, which cannot read the driver objects and fails (ParsingException). It is its CQL literal
                // ("[{street:'x',zip:9}]", "{'k':(1,'a')}"), as a bare UDT or tuple is its CQL text and as a UDT field map of text
                // values holds such a field. A collection whose UDTs a registered codec decoded (beans, maps) keeps the ordinary
                // text conversion. Same rule as the 4.x executor.
                final String literal = structLiteral(value, cqlType);

                return cls.isInstance(literal) ? literal : N.convert(literal, type);
            }

            // A collection for a text type: the text of the collection of each element's text (see textElements), a blob's base64
            // text, an inet's address text, a timestamp's ISO-8601 text, a time's LocalTime text, ...
            final Object textForm = isStructTextClass(cls) ? textElements(value, cqlType) : value;
            final Object converted = toContainerValue(type, textForm, cqlType);

            return cls.isInstance(converted) ? converted : N.convert(converted, type);
        }

        if (cls.isInstance(value)) {
            return value;
        }

        if (isArrayContainerOf(type, value)) {
            // An array is converted as the driver collection of its elements (see isArrayContainerOf).
            final Object converted = toContainerValue(type, arrayElements(value), cqlType);

            return cls.isInstance(converted) ? converted : N.convert(converted, type);
        }

        if (value instanceof UDTValue || value instanceof TupleValue) {
            return toStructValue(type, value);
        }

        if (value instanceof final ByteBuffer byteBuffer && type.isCollection()) {
            // WHY: N.convert converted a blob (ByteBuffer) for a parameterized collection type from the buffer's
            // empty text, so a List<byte[]>, List<String> or Set<String> property read from a blob column (top-level, dotted or a UDT
            // field) became null, and such an element of a list<blob> became [null]. As N.convert holds any other single value for a
            // collection type, the result is that collection of the one blob, converted to the element type by the top-level blob
            // rules (List<byte[]>: its bytes, List<String>: its base64 text, List<ByteBuffer>: the buffer, List<Long>: rejected).
            // Same rule as the 4.x executor.
            final Type<?> elementType = type.elementType();
            final List<Object> single = new ArrayList<>(1);
            single.add(elementType == null ? byteBuffer : toElementValue(elementType, byteBuffer, null));

            return cls.isInstance(single) ? single : N.convert(single, type);
        }

        if (isSingleElementOf(type, value)) {
            // WHY: N.convert converted a single value for a collection or object-array type with no CQL knowledge: a time
            // column's Long nanoseconds into a LocalTime[] (or List<LocalTime>) were read as epoch milliseconds, and a timestamp's
            // Date into a LocalDateTime[] failed with ParsingException. As N.convert holds any other single value for such a type,
            // the result is that container of the one value, converted to the element type as a scalar property of that type is
            // (time nanoseconds as nanos-of-day, a Date in the JVM default zone, a driver LocalDate by its epoch day, an inet as its
            // address text).
            final List<Object> single = new ArrayList<>(1);
            single.add(toElementValue(type.elementType(), value, cqlType));

            return cls.isInstance(single) ? single : N.convert(single, type);
        }

        if (value instanceof final CharSequence text && cls != ByteBuffer.class && !cls.isInstance(value) && holdsByteBufferType(type)) {
            // WHY: text for a collection, map or array of ByteBuffers (a List<ByteBuffer>, Set<ByteBuffer> or ByteBuffer[] property
            // of a text column) is parsed by N.convert as the container's text form, whose elements it decodes from base64 into
            // buffers positioned at their limit, with nothing remaining; a ByteBuffer target itself gets a buffer positioned at 0
            // (convertValue), and so do these (see byteBuffersFromText). Same rule as the 4.x executor.
            final Object fromText = byteBuffersFromText(type, text);

            if (fromText != NOT_A_WRAPPER) {
                return fromText;
            }
        }

        // A time element's Long nanoseconds become a time of day only for a date/time or text element type, as for a top-level
        // column (see timeOfDayValue).
        final Object elementValue = timeOfDayValue(value, cls, cqlType);

        // WHY: a scalar for a parameterized collection or map element type (a set<int> column into a List<List<Long>>
        // property) is converted to that full type, as PropInfo.setPropValue's N.convert of the whole container did before; the raw
        // class (N.convert(3, List.class)) dropped the element type and stored a List<Integer> in it. The same holds
        // for any other parameterized element type: a list<int> column into a List<Optional<Long>> held Optional values of the
        // raw conversion (Optional<String> "7") where a top-level Optional<Long> property holds an Optional<Long>. A blob keeps the
        // blob rules. Same rule as the 4.x executor.
        // WHY: nor does an inet for a parameterized text type (a Comparable<String> property): N.convert rendered "/127.0.0.1" on
        // the Dataset path where toEntity (toPropValue(Class, Object)) holds the address text. Same rule as the 4.x executor.
        return !type.parameterTypes().isEmpty() && !(elementValue instanceof ByteBuffer)
                && !(elementValue instanceof InetAddress && isTextTarget(cls, elementValue)) ? N.convert(elementValue, type) : convertValue(elementValue, cls);
    }

    // Whether value, a driver-decoded collection or map of CQL type cqlType (null when unknown), is read into a text type as its
    // CQL literal (structLiteral): with a known type, one that holds a UDT or tuple whose every such position in value is a driver
    // UDTValue or TupleValue (a codec registered for a UDT or tuple type decodes it to another Java type, which the type's own
    // codec cannot format); without one, a value holding a driver UDTValue or TupleValue at any depth.
    private static boolean holdsStructLiteral(final Object value, final DataType cqlType) {
        return cqlType == null ? holdsDriverStruct(value) : holdsStructType(cqlType) && holdsDriverStructValues(value, cqlType);
    }

    // Whether value is a driver UDTValue or TupleValue, or a collection or map holding one (element, key or value) at any depth.
    private static boolean holdsDriverStruct(final Object value) {
        if (value instanceof UDTValue || value instanceof TupleValue) {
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

    // The first UDTValue in value (itself, or an element, key or value of a collection or map, at any depth), or null.
    private static UDTValue firstUdtValue(final Object value) {
        if (value instanceof final UDTValue udtValue) {
            return udtValue;
        } else if (value instanceof final Collection<?> collection) {
            for (final Object element : collection) {
                final UDTValue udtValue = firstUdtValue(element);

                if (udtValue != null) {
                    return udtValue;
                }
            }
        } else if (value instanceof final Map<?, ?> map) {
            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                UDTValue udtValue = firstUdtValue(entry.getKey());

                if (udtValue == null) {
                    udtValue = firstUdtValue(entry.getValue());
                }

                if (udtValue != null) {
                    return udtValue;
                }
            }
        }

        return null;
    }

    // The CQL literal of value, a driver-decoded collection or map for which holdsStructLiteral(value, cqlType) holds (a column, a
    // UDT field or a collection element): formatted by the codec for cqlType of the registry of the first UDT value in it (the
    // registry that decoded it; the default registry when it holds only tuples or the registry accessor is unavailable). Without
    // the CQL type it is written as the driver's list, set and map codecs write one ("[a,b]", "{a,b}", "{k:v}"), each UDT or tuple
    // value as its own CQL text and any other element as the codec formats it that the registry selects for that element.
    @SuppressWarnings("unchecked")
    private static String structLiteral(final Object value, final DataType cqlType) {
        final UDTValue udtValue = UdtCodecRegistryAccess.GET_CODEC_REGISTRY == null ? null : firstUdtValue(value);
        CodecRegistry registry = udtValue == null ? null : ClassUtil.invokeMethod(udtValue, UdtCodecRegistryAccess.GET_CODEC_REGISTRY);

        if (registry == null) {
            registry = CodecRegistry.DEFAULT_INSTANCE;
        }

        if (cqlType != null) {
            return ((TypeCodec<Object>) registry.codecFor(cqlType)).format(value);
        }

        final StringBuilder sb = new StringBuilder();
        appendCqlLiteral(sb, value, registry);

        return sb.toString();
    }

    // WHY: without the CQL type the whole value used to be formatted by the codec the registry infers for it (codecFor(value)).
    // The registry infers a collection's codec from its FIRST element, and an empty one tells it nothing (it assumes a list of
    // blobs), so a list of lists of UDTs whose first inner list is empty ([[], [{a:2}]]) failed with ClassCastException. Nothing
    // is inferred for a collection now: its syntax depends on its kind only, a UDT or tuple value carries its own type, and a
    // scalar's class selects its codec. Same rule as the 4.x executor.
    @SuppressWarnings("unchecked")
    private static void appendCqlLiteral(final StringBuilder sb, final Object value, final CodecRegistry registry) {
        if (value == null) {
            sb.append("NULL");
        } else if (value instanceof UDTValue || value instanceof TupleValue) {
            sb.append(value); // driver 3 renders a UDT or tuple value as its CQL literal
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
            sb.append(((TypeCodec<Object>) registry.codecFor(value)).format(value));
        }
    }

    /**
     * Converts a UDT or tuple value (one the driver decodes, not of {@code type}'s class) to {@code type}, for a column, a UDT field
     * and a collection element alike, on the {@code extractData} and {@code toEntity} paths:
     * <ul>
     * <li>a parameterized collection or an object array ({@code List<Addr>}, {@code Object[]}, {@code Map<String, Object>[]}) is
     *     that container of the value converted to its element type by these rules;</li>
     * <li>a map is a UDT's field map, keyed by field name in field order, with each field value converted to the map's value
     *     type as a collection element is; for an {@code Object} (or undeclared) value type a UDT anywhere in a field (a nested
     *     UDT at any depth, or an element, key or value of a list, set or map field; not one inside a tuple field, which is kept as
     *     the {@code TupleValue}) is its own field map (a
     *     {@code LinkedHashMap}), such a collection field being copied, and for such a value type or a text one a {@code time} field is its {@code LocalTime}
     *     (its text), as is each {@code time} of a collection field, as in the 4.x executor, also where the value type holds the
     *     text in a collection, array or map ({@code Map<String, List<String>>}); for a text value type (any
     *     {@code CharSequence}: {@code String}, {@code StringBuilder}, ..., or an {@code Optional}-like wrapper of one such as
     *     {@code Optional<String>} or {@code Holder<String>}) a collection
     *     field holding UDTs or tuples is its CQL literal ({@code [{a:9}]}), unless a codec registered for that UDT or tuple type
     *     decoded its elements into another Java type (a bean, a map), which keeps the text conversion of any other collection
     *     (its {@code time} elements, keys and values as {@code LocalTime}s);</li>
     * <li>a bean is a UDT read as a {@link UDTCodec} for that class reads it (fields matched to properties by name or
     *     {@code @Column} name, each converted as a column is); a value type that merely has getters and setters (a
     *     {@code GregorianCalendar}, a {@code ByteBuffer}) is no bean here (see {@link #isStructBeanClass(Class)});</li>
     * <li>a {@code String} or {@code CharSequence} is the value's CQL text ({@code {a:1,b:'x'}}, {@code (1,'x')});</li>
     * <li>any other type is converted by {@code N.convert}, as {@code PropInfo.setPropValue} converts it.</li>
     * </ul>
     * A tuple has no field names, so a map or bean target rejects it; it reads as a {@code TupleValue} (or {@code Object}) or as
     * its CQL text.
     * @throws com.landawn.abacus.exception.ParsingException if {@code value} is a tuple and {@code type} is a map or bean type
     * @throws RuntimeException if a field value cannot be converted to its declared type
     */
    private static Object toStructValue(final Type<?> type, final Object value) throws RuntimeException {
        // WHY: extractData converted a UDT or tuple value by the raw class (N.convert) or kept it whole (toElementValue), while
        // toEntity converted it by PropInfo.setPropValue's N.convert of the declared type, which parses its CQL text: the Dataset held
        // the bare UDTValue in a List<Addr>, List<String>, Object[] or Map<String, Object>[] property where toEntity held a List of
        // Addr, of the text, an Object[] of the value or an array of its field map. Both paths now convert it here, from the driver
        // values rather than its text.
        final Class<?> cls = type.javaType();

        if (((type.isCollection() && !type.parameterTypes().isEmpty()) || type.isObjectArray()) && type.elementType() != null) {
            final List<Object> single = new ArrayList<>(1);
            single.add(toElementValue(type.elementType(), value, null));

            return cls.isInstance(single) ? single : N.convert(single, type);
        }

        if (value instanceof final UDTValue udtValue) {
            if (Map.class.isAssignableFrom(cls)) {
                final List<Type<?>> parameterTypes = type.parameterTypes();
                final Type<?> keyType = parameterTypes.size() == 2 ? parameterTypes.get(0) : null;
                final Type<?> valueType = parameterTypes.size() == 2 ? parameterTypes.get(1) : null;
                final UserType userType = udtValue.getType();
                final Map<Object, Object> map = N.newLinkedHashMap(userType.size());
                int idx = 0;

                final boolean untypedValues = valueType == null || valueType.javaType() == Object.class;

                // Positional, as the UDTCodec map branch reads a UDT (see there).
                for (final UserType.Field field : userType) {
                    final Object fieldValue = mapFieldValue(udtValue, udtValue.getObject(idx++), field.getType(), valueType, untypedValues);
                    map.put(keyType == null ? field.getName() : toElementValue(keyType, field.getName(), null),
                            valueType == null ? fieldValue : toElementValue(valueType, fieldValue, field.getType()));
                }

                return cls.isInstance(map) ? map : N.convert(map, type);
            } else if (isStructBeanClass(cls)) {
                final UserType valueType = udtValue.getType();

                return structBeanBinding(valueType, cls).read(udtValue, valueType);
            }
        } else if (Map.class.isAssignableFrom(cls) || isStructBeanClass(cls)) {
            throw new com.landawn.abacus.exception.ParsingException("Cannot convert the tuple value " + value + " to " + ClassUtil.getCanonicalClassName(cls)
                    + ": a tuple has no field names (read it as a TupleValue or Object, or as its CQL text into a String)");
        }

        if (cls == String.class || cls == CharSequence.class) {
            return value.toString(); // driver 3 renders a UDT or tuple value as its CQL literal
        }

        return N.convert(value, type);
    }

    // Whether a UDT is read into cls as a bean (toStructValue). WHY: Beans.isBeanClass is also true for value types that merely
    // have getters and setters (GregorianCalendar, ByteBuffer), whose abacus Type is no bean type: a UDT read into a GregorianCalendar
    // property was a "bean" Calendar of the current time (earlier versions failed the conversion). Same rule as isBeanParameter and
    // the 4.x executor.
    private static boolean isStructBeanClass(final Class<?> cls) {
        return Beans.isBeanClass(cls) && N.typeOf(cls).isBean();
    }

    // A UDT field value for a map value of a field map (toStructValue): for an untyped (Object) value, a nested UDT, also one inside a
    // collection field, is its own field map (untypedStructValue), as a Map<String, Object> bean property of that UDT is; for an untyped or text value, a time field's Long nanoseconds are its
    // LocalTime (the 4.x executor decodes a time as a LocalTime), and so are those of a collection field holding times; for a text
    // value a collection field holding UDTs or tuples (driver values) is its CQL literal, formatted with udtValue's registry. A text
    // value is also the content of an Optional-like wrapper of text, and, for the time rule, an element, key or value of a declared
    // collection, array or map of text (see textFieldValue). Any other value is returned unchanged, for toElementValue.
    // WHY: the field map left a nested UDT a raw UDTValue (the text-parsing conversion before gave its field map) and a
    // time field a Long ("3723000000000" for a Map<String, String>), where the 4.x executor holds a LocalTime.
    private static Object mapFieldValue(final UDTValue udtValue, final Object fieldValue, final DataType fieldType, final Type<?> valueType,
            final boolean untypedValues) {
        if (!untypedValues) {
            return textFieldValue(udtValue, fieldValue, fieldType, valueType);
        } else if (fieldValue instanceof UDTValue || fieldValue instanceof Collection || fieldValue instanceof Map) {
            return untypedStructValue(fieldValue, fieldType);
        } else if (fieldValue instanceof final Long nanosOfDay && fieldType.getName() == DataType.Name.TIME) {
            return LocalTime.ofNanoOfDay(nanosOfDay);
        }

        return fieldValue;
    }

    // value, a UDT field value of CQL type cqlType (or an element, key or value of one), prepared for its conversion to the declared
    // type declaredType (toElementValue) by the text rules of a field map: where declaredType reads text (a CharSequence type:
    // String, StringBuilder, ...), a time's Long nanoseconds are its LocalTime, a collection or map holding times has them so
    // converted, and one holding UDTs or tuples (driver values) is its CQL literal, formatted with owner's registry. The text
    // positions of declaredType are found through its Optional-like wrappers (Optional<String>, Holder<String>) and, for the time
    // rule, through its collection, array and map element types (List<String>, String[], Map<String, String>), alongside the
    // element types of cqlType. Any other value is returned unchanged.
    // WHY: the rules applied only when the map's value type was itself a CharSequence, so for a Map<String, Optional<String>> or
    // Map<String, Holder<String>> a collection field holding UDTs failed (ParsingException) and a time field read as its nanosecond
    // count ("3723000000000"), which the text-parsing conversion of earlier versions did not do; a Map<String, List<String>> or
    // Map<String, String[]> held the nanosecond count too, where the 4.x executor holds the time's text.
    private static Object textFieldValue(final UDTValue owner, final Object value, final DataType cqlType, final Type<?> declaredType) {
        if (value == null || cqlType == null || declaredType == null) {
            return value;
        }

        final Type<?> type = unwrappedType(declaredType);

        if (CharSequence.class.isAssignableFrom(type.javaType())) {
            if (value instanceof Collection || value instanceof Map) {
                if (holdsStructType(cqlType)) {
                    // WHY: a collection field holding UDTs or tuples reached the String conversion with its raw UDTValue
                    // (TupleValue) elements and failed (ParsingException); it is its CQL literal ("[{a:9},{a:8}]", "[(1,'x')]"), as a
                    // nested UDT field is ("{a:9}"). Same rule as the 4.x executor. Elements a codec registered for their UDT or tuple
                    // type decoded into beans or maps are no driver values to format: they keep the text conversion of any other
                    // collection (toElementValue).
                    // WHY: such a field's time keys/elements/values (a map<time, frozen<udt>>) are still LocalTimes in that
                    // text conversion, as in a collection field holding only times (below), not their Long nanoseconds.
                    return holdsDriverStructValues(value, cqlType) ? cqlLiteral(owner, value, cqlType) : timeOfDayElements(value, cqlType);
                } else if (holdsCqlType(cqlType, true)) {
                    // WHY: a list<time> (set, map) field's Long nanoseconds reached the String conversion as numbers
                    // ("[3723000000000]"); they are its LocalTimes' text, as a time field's (below) and the 4.x executor's.
                    return untypedStructValue(value, cqlType);
                }

                return value;
            }

            return value instanceof final Long nanosOfDay && cqlType.getName() == DataType.Name.TIME ? LocalTime.ofNanoOfDay(nanosOfDay) : value;
        } else if (!holdsTimeElement(cqlType)) {
            // Below a text position only a time changes; the UDTs and tuples of a container type are converted element by element.
            return value;
        }

        final boolean elementContainer = ((type.isCollection() && !type.parameterTypes().isEmpty()) || type.isObjectArray()) && type.elementType() != null;

        if (value instanceof final Collection<?> collection && cqlType.isCollection() && elementContainer) {
            final DataType elementCqlType = typeArgument(cqlType, 0);
            final List<Object> converted = new ArrayList<>(collection.size());
            boolean changed = false;

            for (final Object element : collection) {
                final Object textElement = textFieldValue(owner, element, elementCqlType, type.elementType());
                changed |= textElement != element;
                converted.add(textElement);
            }

            return !changed ? value : value instanceof Set ? new java.util.LinkedHashSet<>(converted) : converted;
        } else if (value instanceof final Map<?, ?> map && cqlType.isCollection() && type.isMap() && type.parameterTypes().size() == 2) {
            final DataType keyCqlType = typeArgument(cqlType, 0);
            final DataType entryValueCqlType = typeArgument(cqlType, 1);
            final Map<Object, Object> converted = N.newLinkedHashMap(map.size());
            boolean changed = false;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object textKey = textFieldValue(owner, entry.getKey(), keyCqlType, type.parameterTypes().get(0));
                final Object textValue = textFieldValue(owner, entry.getValue(), entryValueCqlType, type.parameterTypes().get(1));
                changed |= textKey != entry.getKey() || textValue != entry.getValue();
                converted.put(textKey, textValue);
            }

            return changed ? converted : value;
        } else if (value instanceof Long && cqlType.getName() == DataType.Name.TIME && elementContainer) {
            // A time field for a collection or array of text is its one element (see isSingleElementOf).
            return textFieldValue(owner, value, cqlType, type.elementType());
        }

        return value;
    }

    // type with its Optional-like wrappers (java.util.Optional, u.Optional, u.Nullable, Holder) removed: the declared type of the
    // content they hold, or the wrapper type itself where it declares none (a raw Optional). Same rule as the 4.x executor.
    private static Type<?> unwrappedType(final Type<?> type) {
        Type<?> result = type;

        while (isObjectWrapperClass(result.javaType()) && result.elementType() != null && result.elementType() != result) {
            result = result.elementType();
        }

        return result;
    }

    // An untyped (Object) value of a UDT field map with no raw UDTValue anywhere in it: a UDT is its field map (whose own untyped
    // fields are converted alike, so a UDT nested at any depth is one), and a collection or map whose CQL type holds a UDT (a
    // list<frozen<udt>>, set<...>, map<text, frozen<udt>>, nested collections) is a copy with its UDT elements, keys and values so
    // converted (an ArrayList, a LinkedHashSet for a set, a LinkedHashMap, in the driver's order). Any other value, including a
    // collection whose CQL type holds no UDT or time (not walked) and a tuple, is returned unchanged; a time element (Long
    // nanoseconds) of such a collection is its LocalTime.
    // WHY: the text-parsing conversion before gave a list<frozen<udt>> field of a UDT read into a Map<String, Object>
    // as a list of field maps; the field map kept the raw UDTValue elements.
    private static Object untypedStructValue(final Object value, final DataType cqlType) {
        if (value instanceof UDTValue) {
            return toStructValue(STRUCT_FIELD_MAP_TYPE, value);
        } else if (value instanceof final Long nanosOfDay && cqlType != null && cqlType.getName() == DataType.Name.TIME) {
            // An element of a list<time> (set, map) field: its LocalTime, as a time field's (mapFieldValue) and the 4.x executor's.
            return LocalTime.ofNanoOfDay(nanosOfDay);
        } else if (!(value instanceof Collection || value instanceof Map) || cqlType == null || !holdsCqlType(cqlType, true)) {
            return value;
        } else if (value instanceof final Collection<?> collection) {
            final DataType elementType = typeArgument(cqlType, 0);
            final List<Object> converted = new ArrayList<>(collection.size());

            for (final Object element : collection) {
                converted.add(untypedStructValue(element, elementType));
            }

            return value instanceof Set ? new java.util.LinkedHashSet<>(converted) : converted;
        }

        final Map<?, ?> map = (Map<?, ?>) value;
        final DataType keyType = typeArgument(cqlType, 0);
        final DataType entryValueType = typeArgument(cqlType, 1);
        final Map<Object, Object> converted = N.newLinkedHashMap(map.size());

        for (final Map.Entry<?, ?> entry : map.entrySet()) {
            converted.put(untypedStructValue(entry.getKey(), keyType), untypedStructValue(entry.getValue(), entryValueType));
        }

        return converted;
    }

    // Whether cqlType is a UDT (or, with orTime, a time) or a collection holding one at any depth. A tuple is not walked: its values
    // stay as decoded.
    private static boolean holdsCqlType(final DataType cqlType, final boolean orTime) {
        if (cqlType instanceof UserType || (orTime && cqlType.getName() == DataType.Name.TIME)) {
            return true;
        } else if (!cqlType.isCollection()) {
            return false;
        }

        for (final DataType typeArgument : cqlType.getTypeArguments()) {
            if (holdsCqlType(typeArgument, orTime)) {
                return true;
            }
        }

        return false;
    }

    // value, a driver-decoded collection or map of CQL type cqlType, with each Long of a time position (an element, key or value
    // at any collection depth) its LocalTime: a copy (an ArrayList, a LinkedHashSet for a set, a LinkedHashMap, in the driver's
    // order) when the type holds a time outside a UDT or tuple, else value itself. A UDT or tuple position, whatever a codec decoded
    // it into (a bean, a map), is left as is.
    private static Object timeOfDayElements(final Object value, final DataType cqlType) {
        if (value instanceof final Long nanosOfDay && cqlType != null && cqlType.getName() == DataType.Name.TIME) {
            return LocalTime.ofNanoOfDay(nanosOfDay);
        } else if (cqlType == null || !holdsTimeElement(cqlType)) {
            return value;
        } else if (value instanceof final Collection<?> collection) {
            final DataType elementType = typeArgument(cqlType, 0);
            final List<Object> converted = new ArrayList<>(collection.size());

            for (final Object element : collection) {
                converted.add(timeOfDayElements(element, elementType));
            }

            return value instanceof Set ? new java.util.LinkedHashSet<>(converted) : converted;
        } else if (value instanceof final Map<?, ?> map) {
            final DataType keyType = typeArgument(cqlType, 0);
            final DataType entryValueType = typeArgument(cqlType, 1);
            final Map<Object, Object> converted = N.newLinkedHashMap(map.size());

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                converted.put(timeOfDayElements(entry.getKey(), keyType), timeOfDayElements(entry.getValue(), entryValueType));
            }

            return converted;
        }

        return value;
    }

    // Whether cqlType is a time, or a collection holding one at any depth (a UDT or tuple is not walked).
    private static boolean holdsTimeElement(final DataType cqlType) {
        if (cqlType.getName() == DataType.Name.TIME) {
            return true;
        } else if (!cqlType.isCollection()) {
            return false;
        }

        for (final DataType typeArgument : cqlType.getTypeArguments()) {
            if (holdsTimeElement(typeArgument)) {
                return true;
            }
        }

        return false;
    }

    // Whether cqlType is a UDT or a tuple, or a collection holding one at any depth.
    private static boolean holdsStructType(final DataType cqlType) {
        if (cqlType instanceof UserType || cqlType instanceof TupleType) {
            return true;
        } else if (!cqlType.isCollection()) {
            return false;
        }

        for (final DataType typeArgument : cqlType.getTypeArguments()) {
            if (holdsStructType(typeArgument)) {
                return true;
            }
        }

        return false;
    }

    // Whether every UDT and tuple of cqlType in value (a driver-decoded value of that type) is a driver UDTValue or TupleValue, and
    // every collection of it a Collection or Map: a codec registered for a UDT, tuple or collection type decodes it to its own Java
    // type (a bean, a Map), which the driver's own codecs cannot format.
    private static boolean holdsDriverStructValues(final Object value, final DataType cqlType) {
        if (value == null || cqlType == null) {
            return true;
        } else if (cqlType instanceof UserType) {
            return value instanceof UDTValue;
        } else if (cqlType instanceof TupleType) {
            return value instanceof TupleValue;
        } else if (!cqlType.isCollection()) {
            return true;
        } else if (value instanceof final Collection<?> collection) {
            final DataType elementType = typeArgument(cqlType, 0);

            for (final Object element : collection) {
                if (!holdsDriverStructValues(element, elementType)) {
                    return false;
                }
            }

            return true;
        } else if (value instanceof final Map<?, ?> map) {
            final DataType keyType = typeArgument(cqlType, 0);
            final DataType entryValueType = typeArgument(cqlType, 1);

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                if (!holdsDriverStructValues(entry.getKey(), keyType) || !holdsDriverStructValues(entry.getValue(), entryValueType)) {
                    return false;
                }
            }

            return true;
        }

        return false;
    }

    // The CQL literal of value, the field of udtValue of CQL type cqlType, as the codec that decoded it formats it: the one the
    // UDT's own registry holds for cqlType.
    // WHY: the default registry's codec was used, which, for a field whose elements a codec registered in the UDT's registry
    // decoded, is not the codec that decoded them; the UDT's registry is the one udtValue.getObject read the field with.
    @SuppressWarnings("unchecked")
    private static String cqlLiteral(final UDTValue udtValue, final Object value, final DataType cqlType) {
        final CodecRegistry registry = UdtCodecRegistryAccess.GET_CODEC_REGISTRY == null ? null
                : ClassUtil.invokeMethod(udtValue, UdtCodecRegistryAccess.GET_CODEC_REGISTRY);

        return ((TypeCodec<Object>) (registry == null ? CodecRegistry.DEFAULT_INSTANCE : registry).codecFor(cqlType)).format(value);
    }

    private static final Type<?> STRUCT_FIELD_MAP_TYPE = com.landawn.abacus.type.TypeFactory.getType("Map<String, Object>");

    // UdtBeanBinding per (bean class, UDT field names) for toStructValue, which reads a UDT into a bean as a UDTCodec does; the
    // binding resolves the field-to-property mapping once. A lookup is by bean class, then by the user type's field-name list (in
    // field order), in an immutable HashMap that a miss replaces (copy on write). Bounded: cleared when it holds more than
    // STRUCT_BEAN_BINDING_POOL_LIMIT bindings.
    // WHY: this cache held a UDTCodec keyed by (and holding) the driver's UserType, which holds its CodecRegistry (a custom
    // registry with the user's codecs, and through them anything they reference), so the static cache kept a closed Cluster's
    // registry reachable (up to the limit; a schema refresh also brings new, equal UserType instances). Reading a UDT into a bean
    // needs only its field names: the value itself carries its type (the field types) and registry. Same rule as the 4.x executor.
    private static final Map<Class<?>, Map<List<String>, UdtBeanBinding>> structBeanBindingPool = new java.util.concurrent.ConcurrentHashMap<>();
    private static final int STRUCT_BEAN_BINDING_POOL_LIMIT = 1024;
    private static int structBeanBindingCount; // guarded by structBeanBindingPool

    // The last user type looked up per bean class, weakly held (so it keeps no UserType or registry reachable), and its binding:
    // the driver hands every value of a column the same UserType instance, so a lookup for the next row is an identity check
    // that allocates nothing, where building the field-name key allocates per UDT value. An immutable slot that a miss replaces.
    private record StructBeanSlot(java.lang.ref.WeakReference<UserType> userType, UdtBeanBinding binding) {
    }

    private static final Map<Class<?>, StructBeanSlot> structBeanBindingSlots = new java.util.concurrent.ConcurrentHashMap<>();

    private static UdtBeanBinding structBeanBinding(final UserType userType, final Class<?> beanClass) {
        final StructBeanSlot slot = structBeanBindingSlots.get(beanClass);

        // A cleared reference (null) never matches: userType is a non-null driver type.
        if (slot != null && userType != null && slot.userType().get() == userType) {
            return slot.binding();
        }

        final UdtBeanBinding binding = structBeanBinding(udtFieldNames(userType), beanClass);
        structBeanBindingSlots.put(beanClass, new StructBeanSlot(new java.lang.ref.WeakReference<>(userType), binding));

        return binding;
    }

    private static UdtBeanBinding structBeanBinding(final List<String> fieldNames, final Class<?> beanClass) {
        final Map<List<String>, UdtBeanBinding> byFields = structBeanBindingPool.get(beanClass);
        final UdtBeanBinding binding = byFields == null ? null : byFields.get(fieldNames);

        if (binding != null) {
            return binding;
        }

        synchronized (structBeanBindingPool) {
            if (structBeanBindingCount >= STRUCT_BEAN_BINDING_POOL_LIMIT) {
                structBeanBindingPool.clear();
                structBeanBindingSlots.clear();
                structBeanBindingCount = 0;
            }

            final Map<List<String>, UdtBeanBinding> current = structBeanBindingPool.get(beanClass);
            UdtBeanBinding result = current == null ? null : current.get(fieldNames);

            if (result == null) {
                result = new UdtBeanBinding(beanClass, fieldNames);
                final Map<List<String>, UdtBeanBinding> copy = current == null ? new HashMap<>() : new HashMap<>(current);
                copy.put(fieldNames, result);
                structBeanBindingPool.put(beanClass, copy);
                structBeanBindingCount++;
            }

            return result;
        }
    }

    // The field names of userType by POSITION (decode reads getObject(idx), encode writes position idx), as a new immutable list:
    // from the positional field iteration, since driver 3's getFieldNames() is not documented to preserve field order (it only
    // returns the names "as a collection").
    private static List<String> udtFieldNames(final UserType userType) {
        final String[] fieldNames = new String[userType.size()];
        int idx = 0;

        for (final UserType.Field field : userType) {
            fieldNames[idx++] = field.getName();
        }

        return List.of(fieldNames);
    }

    /**
     * The binding of a UDT's fields (by name, in field order) to the properties of a bean class, and the reading of a UDT value
     * into such a bean, as {@link UDTCodec} reads one. Session-independent: it holds no driver type or codec registry (the field
     * types come from the user type passed to each read).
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
         * Reads {@code udtValue} of {@code userType} (a user type with this binding's field names) into a new bean, each field
         * converted with the CQL type {@code userType} gives it.
         * @throws RuntimeException if reading a UDT field, creating the bean, or assigning a property fails
         */
        Object read(final UDTValue udtValue, final UserType userType) throws RuntimeException {
            final BeanInfo beanInfo = ParserUtil.getBeanInfo(beanClass);
            final PropInfo[] propInfos = propInfos(beanInfo);
            final Object targetBean = beanInfo.createBeanResult();
            final Iterator<UserType.Field> fields = userType.iterator();
            PropInfo propInfo = null;

            // Advance metadata alongside values. Looking each field up from the beginning made decoding UDTs with many time or
            // collection properties quadratic in their field count. Read by position: driver 3 resolves a String field name as a
            // CQL identifier and lower-cases it unless quoted, so a case-sensitive field such as "firstName" is not found by it.
            for (int idx = 0; idx < propInfos.length; idx++) {
                final DataType fieldType = fields.next().getType();
                propInfo = propInfos[idx];

                if (propInfo != null && !isReadOnlyProperty(propInfo)) {
                    propInfo.setPropValue(targetBean, toPropValue(propInfo, udtValue.getObject(idx), fieldType));
                }
            }

            return beanInfo.finishBeanResult(targetBean);
        }
    }

    // Whether value is a single driver value that toElementValue converts as the one element of type, a parameterized collection or
    // an object array: not a container, a blob (which keeps the blob rules), text (which N.convert parses as the container's text
    // form, a text column holding "[1, 2]" into a List<Integer>) or a UDT or tuple value (toStructValue, which applies the same rule).
    // WHY: nor an array other than byte[], which is a container too (see isArrayContainerOf). A byte[] (a blob a registered
    // codec decoded to byte[]: a custom type's codec, or the elements of a collection codec; the driver decodes a blob column or
    // field itself, as a ByteBuffer) stays the one element, as a ByteBuffer blob is: List<byte[]> [[1, 2]], List<ByteBuffer> [its
    // buffer], List<String> [its base64 text] (see convertValue);
    // and so does an array of the element type when that is an array type (see isArrayElementOf).
    private static boolean isSingleElementOf(final Type<?> type, final Object value) {
        return value != null && ((type.isCollection() && !type.parameterTypes().isEmpty()) || type.isObjectArray()) && type.elementType() != null
                && !(value instanceof Collection) && !(value instanceof Map) && !(value instanceof CharSequence) && !(value instanceof ByteBuffer)
                && !(value instanceof UDTValue) && !(value instanceof TupleValue) && !isArrayContainerOf(type, value) && !type.javaType().isInstance(value);
    }

    // Whether value is an array that already is an element of type, whose element type is an array type: an int[] for a List<int[]>,
    // a String[] for a List<String[]> is the one element ([[1, 2]]), not split into its elements ([[1], [2]]). An element type that
    // merely accepts an array (List<Object> for a String[]) does not count: that array is still converted as a container ([a, b]).
    private static boolean isArrayElementOf(final Type<?> type, final Object value) {
        final Class<?> elementClass = type.elementType() == null ? null : type.elementType().javaType();

        return elementClass != null && elementClass.isArray() && elementClass.isInstance(value);
    }

    // Whether value is an array (a driver value a registered array codec decoded, such as an int[] or String[] for a list<int> or
    // list<text> column) that toElementValue converts as the container it is, for type, a parameterized collection or an object array
    // it is not already an instance of. A byte[] is a blob (see isSingleElementOf).
    // WHY: such an array was taken for the one element of the collection (an int[] {1, 2} into a List<Integer> became the
    // element "[1, 2]", NumberFormatException; a String[] into a List<String> became [[a, b]]); converted by N.convert alone, as earlier versions
    // did, its elements would miss the CQL element rules a driver collection gets (a long[] of time nanoseconds into a
    // List<LocalTime> read as epoch milliseconds). It is boxed to a List (arrayElements) and converted as a driver collection is
    // (toContainerValue): [1, 2], [a, b], the times of day. An array of an array element type (an int[] for a List<int[]>) is the one
    // element instead (isArrayElementOf, isSingleElementOf).
    private static boolean isArrayContainerOf(final Type<?> type, final Object value) {
        return isNonByteArray(value) && ((type.isCollection() && !type.parameterTypes().isEmpty()) || type.isObjectArray()) && type.elementType() != null
                && !type.javaType().isInstance(value) && !isArrayElementOf(type, value);
    }

    private static boolean isNonByteArray(final Object value) {
        return value != null && value.getClass().isArray() && !(value instanceof byte[]);
    }

    // Whether value is a map (a map column, UDT field, element, key or value) that toElementValue reads into type as the one
    // element of that container, converted to the element type: type is a parameterized collection or an object array whose
    // element type, with its Optional-like wrappers removed (see unwrappedType), is a text class (List<String>, Set<CharSequence>,
    // String[], List<Optional<String>>) or a map type (List<Map<String, String>>, Map[]). That is the shape N.convert gave such a
    // target (the map as its one element), now with the map's own rules: its text as a text target holds it (a blob value's base64
    // text, a time's text; see textElements), or the map as a map property of that type holds it. Same rule as the 4.x executor.
    private static boolean isMapAsOneElementOf(final Type<?> type, final Object value) {
        if (!(value instanceof Map) || type == null || !((type.isCollection() && !type.parameterTypes().isEmpty()) || type.isObjectArray())
                || type.elementType() == null) {
            return false;
        }

        final Type<?> elementType = unwrappedType(type.elementType());

        return isStructTextClass(elementType.javaType()) || elementType.isMap();
    }

    // The elements of an array, primitive ones boxed, as a new List.
    private static List<Object> arrayElements(final Object array) {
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
    private static Object toArrayElement(final Object value, final Class<?> componentType, final ColumnDefinitions columnDefinitions, final int index)
            throws RuntimeException {
        return value == null || componentType.isInstance(value) ? value : decodeValue(value, componentType, columnDefinitions, index);
    }

    /**
     * Converts the driver-decoded value of column {@code index} to {@code targetClass}, a target without a declared type (a
     * single-value row class, an array row's component type, a Dataset column of a raw class): a time column's nanoseconds for a
     * date/time target are its time of day ({@code timeOfDayValue}); a UDT or tuple value read into a text class ({@code String},
     * {@code CharSequence}, {@code StringBuilder}, {@code StringBuffer}), a map or a bean is converted as a property of that class
     * converts it (see {@link #toStructValue(Type, Object)}): its CQL text, the UDT's field map, the UDT read as that bean (a tuple,
     * which has no field names, is rejected for a map or bean target), and so is one read into an object array
     * ({@code queryForSingleValue(Map[].class)}, an array of beans): the array of the one value so converted; a {@code list},
     * {@code set} or {@code map} read into a text class is its text as a property of that class holds it (the CQL literal of one
     * holding driver UDT or tuple values, else the text of its elements' texts, see {@link #toElementValue(Type, Object, DataType)}),
     * and a map read into an array of text or of maps ({@code String[]}, {@code Map[]}) the array of the one element, the map's text
     * or the map converted; any other value is converted by {@link #convertValue(Object, Class)}.
     * @throws RuntimeException if {@code value} cannot be converted to {@code targetClass}
     */
    @SuppressWarnings("unchecked")
    private static <T> T decodeValue(final Object value, final Class<T> targetClass, final ColumnDefinitions columnDefinitions, final int index)
            throws RuntimeException {
        if ((value instanceof UDTValue || value instanceof TupleValue) && !targetClass.isInstance(value)
                && (isStructTextClass(targetClass) || Map.class.isAssignableFrom(targetClass) || isStructBeanClass(targetClass)
                        || (targetClass.isArray() && !targetClass.getComponentType().isPrimitive()))) {
            // WHY: a UDT or tuple value read into a Map or bean class without a declared type (queryForSingleValue(Map.class), a
            // Map[] or Bean[] row) was converted by N.convert from its CQL text: a blob field became a number (0x4142 read as
            // 16706), a timestamp its epoch milliseconds and a time its nanosecond text, silently, and a tuple failed with an
            // unrelated ParsingException. A property of that class holds the UDT's field map or the bean (toStructValue), and so
            // does this target; a tuple is rejected for a map or bean there, as everywhere. So does an object array of them
            // (queryForSingleValue(Map[].class)): the array of the one value so converted. Same rule as the 4.x executor.
            return (T) toElementValue(N.typeOf(targetClass), value, columnDefinitions.getType(index));
        } else if (value instanceof Map && targetClass.isArray() && isMapAsOneElementOf(N.typeOf(targetClass), value)) {
            // A map read into String[] or Map[] (a single-value row class): the map as the one element, as for a property of that type.
            return (T) toElementValue(N.typeOf(targetClass), value, columnDefinitions.getType(index));
        } else if ((value instanceof Collection || value instanceof Map) && isStructTextClass(targetClass)) {
            // WHY: a collection of UDT or tuple values read into a single-value String.class row or a String[] row reached
            // N.convert, which cannot read the driver objects and fails (ParsingException), where a bare UDT or tuple column gives
            // its CQL text. Every collection or map for a text class takes the rules of toElementValue (also for the text of its
            // other elements: see textElements). Same rule as the 4.x executor.
            return (T) toElementValue(N.typeOf(targetClass), value, columnDefinitions.getType(index));
        }

        return convertValue(timeOfDayValue(value, targetClass, columnDefinitions, index), targetClass);
    }

    // Driver 3 decodes a CQL time as a Long of nanoseconds since midnight (its default codec), but N.convert and
    // PropInfo.setPropValue read a Long as epoch milliseconds, so a LocalTime, java.sql.Time, or other date/time target got a
    // wrong time of day (a Date read back from a time written from it landed in the year 2606). These helpers build the time of day from the nanosecond count for a time column/field and return any other value
    // unchanged. The target and value are checked first, so the column type is only resolved for a Long read into a time type or
    // into a text class (which receives the time's text, see below; a text column never yields a Long).
    private static Object timeOfDayValue(final Object value, final Class<?> targetClass, final ColumnDefinitions columnDefinitions, final int index) {
        return value instanceof Long && (isTimeOfDayTarget(targetClass) || isStructTextClass(targetClass))
                ? timeOfDayValue(value, targetClass, columnDefinitions.getType(index))
                : value;
    }

    // The date/time types that a time column or UDT field accepts when bound (see toTimeOfDay), so each reads back.
    private static boolean isTimeOfDayTarget(final Class<?> targetClass) {
        return targetClass == LocalTime.class || Date.class.isAssignableFrom(targetClass) || java.util.Calendar.class.isAssignableFrom(targetClass)
                || targetClass == java.time.Instant.class || targetClass == java.time.LocalDateTime.class || targetClass == java.time.OffsetDateTime.class
                || targetClass == java.time.ZonedDateTime.class || targetClass == java.time.OffsetTime.class;
    }

    private static Object timeOfDayValue(final Object value, final Class<?> targetClass, final DataType cqlType) {
        if (!(value instanceof final Long nanosOfDay) || cqlType == null || cqlType.getName() != DataType.Name.TIME) {
            return value;
        } else if (isTimeOfDayTarget(targetClass)) {
            return fromTimeOfDay(LocalTime.ofNanoOfDay(nanosOfDay), targetClass);
        }

        // WHY: a time read into a text target (a String, CharSequence, StringBuilder or StringBuffer property, the content of an
        // Optional<String>, an element of a List<String>, a single-value String target) was the text of its nanosecond count
        // ("3723123456789"), where the 4.x executor, which decodes a time as a LocalTime, gives "01:02:03.123456789", and a time
        // field of a UDT read into a Map<String, String> already reads so. The LocalTime is returned for the text conversion that
        // follows. Numeric and untyped targets (Long, BigInteger, Object) keep the nanosecond count.
        return isStructTextClass(targetClass) ? LocalTime.ofNanoOfDay(nanosOfDay) : value;
    }

    /**
     * Converts a CQL time of day to a date/time target: the time itself for {@code LocalTime}, and otherwise that time of day on
     * 1970-01-01 in the current JVM default zone, the date a {@code java.sql.Time} carries. A value bound from such a type
     * therefore reads back with the same local time of day, for a {@code Date} while the JVM default zone is unchanged (it is
     * bound in the zone captured when Abacus initialized); the date part is not stored. A {@code Timestamp} keeps nanoseconds.
     */
    private static Object fromTimeOfDay(final LocalTime localTime, final Class<?> targetClass) {
        if (targetClass == LocalTime.class) {
            return localTime;
        } else if (targetClass == java.sql.Time.class) {
            // N.convert cannot turn a LocalTime with a fractional second ("10:15:30.123...") or on a whole minute ("10:15") into
            // a java.sql.Time (it parses the text): same local time of day on 1970-01-01 as Time.valueOf gives, plus the
            // milliseconds (as the 4.x executor does).
            final java.sql.Time time = java.sql.Time.valueOf(localTime);
            time.setTime(time.getTime() + localTime.getNano() / 1_000_000);

            return time;
        }

        final java.time.LocalDateTime dateTime = java.time.LocalDate.EPOCH.atTime(localTime);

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
        } else if (targetClass == java.time.Instant.class) {
            return zonedDateTime.toInstant();
        }

        // Date (including java.sql.Timestamp) and Calendar: N.convert reads a LocalDateTime in the current default zone.
        return N.convert(dateTime, targetClass);
    }

    // N.newCollection and IntFunctions.ofMap return a mutable stand-in for a row class they cannot create as such (an
    // ArrayList for ImmutableList, a HashSet for ImmutableSet, a HashMap for ImmutableMap, a TreeMap for ImmutableSortedMap).
    // WHY (2026-10-27): handing the stand-in back as the row put HashMaps into a List<ImmutableMap> (toList/list/stream), which
    // failed with ClassCastException only where the caller read a row, and a UDTCodec for such a class decoded to an ArrayList
    // or HashMap (N.newCollection/N.newMap there). N.convert copies such a stand-in into the requested
    // immutable type, keeping the column values as they are; a stand-in that it cannot turn into the row class (an EnumMap row
    // class, whose keys must be enums, or an AbstractQueue) now fails with IllegalArgumentException instead of being returned as
    // a row of another class (a HashMap or LinkedList). Same rule as the BigQuery executor.
    private static Object toRowClass(final Object row, final Class<?> rowClass) {
        return rowClass.isInstance(row) ? row : N.convert(row, rowClass);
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

    private static Object readNestedRow(final Row row, final Class<?> componentType) {
        if (componentType != Object.class && componentType.isInstance(row)) {
            return row;
        }

        if (componentType == Object.class) {
            return readRow(row, Object[].class);
        }

        return readRow(row, componentType);
    }

    /**
     * Reads a single {@link Row} and converts it to {@code rowClass}.
     *
     * <p>Internal dispatcher used by the public conversion helpers. Behavior by
     * {@code rowClass}:</p>
     * <ul>
     *   <li>A raw-row class ({@link Row}, {@code Object} or another supertype of {@code Row}): the row itself, whatever its
     *       column count</li>
     *   <li>{@code null} or an object-array class: each column becomes an array element, converted to
     *       the array's component type; nested {@link Row}s are recursively mapped to that component type,
     *       or flattened to {@code Object[]} for an untyped array</li>
     *   <li>{@link Collection} class: a fresh collection of column values</li>
     *   <li>{@link Map} class: a fresh map keyed by column name</li>
     *   <li>Bean class: delegates to {@link #toEntity(Row, Class)}</li>
     *   <li>Single-value type: only legal when the row has exactly one column; the value
     *       is converted to {@code T}; a {@code NULL} column yields the default value of {@code T}: the primitive
     *       default, an empty value for Optional/Nullable/OptionalInt-like types, or {@code null} for a wrapper or
     *       other reference type</li>
     * </ul>
     *
     * @param <T> the target type
     * @param row the Cassandra Row to read, or {@code null}
     * @param rowClass the target class, or {@code null} to default to {@code Object[]}
     * @return the converted object, or {@link N#defaultValueOf(Class)} when {@code row} is {@code null}
     *         and {@code rowClass} is non-null
     * @throws IllegalArgumentException if {@code rowClass} is a single-value type but the row has a column count other than one
     * @throws RuntimeException if a column value cannot be converted to the requested Java type or a bean property
     *         cannot be written
     */
    @SuppressWarnings({ "rawtypes", "null" })
    private static <T> T readRow(final Row row, final Class<T> rowClass) throws IllegalArgumentException, RuntimeException {
        if (row == null) {
            return rowClass == null ? null : N.defaultValueOf(rowClass);
        }

        // WHY: a raw-row class (Row.class, Object.class or another supertype of Row) is the row itself, as toList documents and
        // returns (resultSet.all()). Earlier versions read such a class as a single-value type: a one-column row gave its column value (for
        // Row.class, that value converted to Row), not the row toList gives, and a wider row failed with IllegalArgumentException.
        // Same rule as the 4.x executor.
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
            final Object[] a = N.newArray(componentType, columnCount);

            for (int i = 0; i < columnCount; i++) {
                value = row.getObject(i);

                if (value instanceof Row) {
                    a[i] = readNestedRow((Row) value, componentType);
                } else {
                    a[i] = toArrayElement(value, componentType, columnDefinitions, i);
                }
            }

            res = a;
        } else if (rowType.isCollection()) {
            final Collection<Object> c = newRowCollection(rowClass, columnCount);

            for (int i = 0; i < columnCount; i++) {
                value = row.getObject(i);

                if (value instanceof Row) {
                    // WHY: a nested row's list is a column value too: a sorted row collection (TreeSet, PriorityQueue, ...) rejects
                    // the non-comparable list, which was a bare ClassCastException not naming the column.
                    addRowValue(c, "Column", columnDefinitions.getName(i), readRow((Row) value, List.class));
                } else {
                    addRowValue(c, "Column", columnDefinitions.getName(i), value);
                }
            }

            res = toRowClass(c, rowClass);
        } else if (rowType.isMap()) {
            res = toRowClass(toMap(row, IntFunctions.ofMap((Class<Map>) rowClass)), rowClass);
        } else if (rowType.isBean()) {
            res = toEntity(row, rowClass);
        } else if (columnCount == 1) {
            value = row.getObject(0);

            // A NULL column goes through convertValue like createRowMapper's: a primitive class token yields its default.
            if (value != null && rowClass.isAssignableFrom(value.getClass())) {
                res = value;
            } else {
                res = decodeValue(value, rowClass, columnDefinitions, 0);
            }

        } else {
            throw new IllegalArgumentException("Column count must be 1 to map a row to the single-value type: " + ClassUtil.getCanonicalClassName(rowClass)
                    + ", but the row has " + columnCount + " columns");
        }

        return (T) res;
    }

    /**
     * Builds a specialized {@code Row -> T} mapper for the given target class and column metadata.
     *
     * <p>The returned function chooses one of several strategies up front (array, collection,
     * map, bean, or single-value) and uses that strategy for every row. Single-value conversions
     * check each decoded value independently: a value already of the requested type is reused,
     * while other values, including {@code NULL}, receive the normal target conversion.</p>
     *
     * @param <T> the target type
     * @param rowClass the target class for row conversion
     * @param columnDefinitions the column definitions of the result set
     * @return a function that maps {@link Row} to {@code T}
     * @throws IllegalArgumentException if {@code rowClass} is a single-value type but the result set has a column count other than one
     */
    @SuppressWarnings("rawtypes")
    private static <T> Function<Row, T> createRowMapper(final Class<T> rowClass, final ColumnDefinitions columnDefinitions) throws IllegalArgumentException {
        // WHY: a raw-row class is the row itself, as for readRow (see there).
        if (rowClass != null && rowClass.isAssignableFrom(Row.class)) {
            return row -> (T) row;
        }

        final Type<?> rowType = rowClass == null ? null : N.typeOf(rowClass);
        final int columnCount = columnDefinitions.size();

        Function<Row, T> mapper = null;

        if (rowType == null || rowType.isObjectArray()) {
            final Class<?> componentType = rowClass == null ? Object.class : rowClass.getComponentType();

            mapper = row -> {
                // WHY: the column count (and each column's type, for toArrayElement) comes from the first row's definitions; a row
                // with other definitions (another column order, fewer or more columns) was read under them: converted by another
                // column's type, failing with IndexOutOfBoundsException or truncated. Such a row is read by its own definitions.
                if (row.getColumnDefinitions() != columnDefinitions) {
                    return readRow(row, rowClass);
                }

                final Object[] a = N.newArray(componentType, columnCount);
                Object value = null;

                for (int i = 0; i < columnCount; i++) {
                    value = row.getObject(i);

                    if (value instanceof Row) {
                        a[i] = readNestedRow((Row) value, componentType);
                    } else {
                        a[i] = toArrayElement(value, componentType, columnDefinitions, i);
                    }
                }

                return (T) a;
            };

        } else if (rowType.isCollection()) {
            final String[] columnNames = new String[columnCount];

            for (int i = 0; i < columnCount; i++) {
                columnNames[i] = columnDefinitions.getName(i);
            }

            mapper = row -> {
                // WHY: as for an array row: a row with other definitions than the first row's is read by its own (readRow), not
                // positionally under the first row's column count and names.
                if (row.getColumnDefinitions() != columnDefinitions) {
                    return readRow(row, rowClass);
                }

                final Collection<Object> c = newRowCollection(rowClass, columnCount);
                Object value = null;

                for (int i = 0; i < columnCount; i++) {
                    value = row.getObject(i);

                    // A nested row's list goes through addRowValue too (see readRow).
                    addRowValue(c, "Column", columnNames[i], value instanceof Row ? readRow((Row) value, List.class) : value);
                }

                return (T) toRowClass(c, rowClass);
            };
        } else if (rowType.isMap()) {
            // WHY: the factory is resolved at the first row, not here: IntFunctions.ofMap throws for a Map class it cannot create
            // (SequencedMap, an abstract AbstractMap subclass, ImmutableBiMap), and this mapper is built before the rows are
            // looked at, so toList/list of such a class failed for an EMPTY result too, which has no row to create a map for
            // (earlier versions resolved the factory per row and returned an empty list). Same rule as the 4.x executor.
            final IntFunction<Map<String, Object>> mapSupplier = lazyMapSupplier((Class) rowClass);
            final String[] columnNames = new String[columnCount];

            for (int i = 0; i < columnCount; i++) {
                columnNames[i] = columnDefinitions.getName(i);
            }

            mapper = row -> {
                N.checkArgNotNull(row, cs.row);

                // WHY: this fast path resolves the column names once, from the first row's definitions (earlier versions called toMap per row,
                // which reads each row by its own definitions). Read positionally under them, a row with other definitions (another
                // column order, fewer columns) would be mislabelled ({name=2, id=Grace}) or fail with IndexOutOfBoundsException, so
                // such a row is read by its own definitions (toMap), as the bean branch does (toEntity).
                if (row.getColumnDefinitions() != columnDefinitions) {
                    return (T) toRowClass(toMap(row, mapSupplier), rowClass);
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

                return (T) toRowClass(map, rowClass);
            };
        } else if (rowType.isBean()) {
            // The property (or dotted property chain) of each column is resolved once, here, from the definitions of the first
            // row this mapper is created for (as toEntity resolves it per row: the property named after the column, then the one
            // whose @Column name it is), so the rows of one result set are not resolved again per row.
            final BeanInfo entityInfo = ParserUtil.getBeanInfo(rowClass);
            final Map<String, String> column2FieldNameMap = QueryUtil.columnToPropNameMap(rowClass);
            final PropInfo[] propInfos = new PropInfo[columnCount];
            @SuppressWarnings("unchecked")
            final List<PropInfo>[] dottedChains = new List[columnCount];
            final String[] dottedNames = new String[columnCount];

            for (int i = 0; i < columnCount; i++) {
                String propName = columnDefinitions.getName(i);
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

                // WHY: the precomputed properties are positional under the first row's definitions; a row with other definitions
                // (another column order, fewer or more columns, a reused mapper) read under them would set a column's value on
                // another column's property ({id=Grace}) or fail with IndexOutOfBoundsException, so such a row is read by its own
                // definitions (toEntity), as the map and array branches do.
                if (row.getColumnDefinitions() != columnDefinitions) {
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
                            propInfo.setPropValue(entity, toPropValue(propInfo, propValue, columnDefinitions, i));
                        } else {
                            propInfo.setPropValue(entity, readRow((Row) propValue, parameterType));
                        }
                    } else if (dottedChains[i] != null) {
                        propValue = row.getObject(i);
                        final List<PropInfo> chain = dottedChains[i];
                        final Object nestedValue = toNestedPropValue(chain, propValue, columnDefinitions, i);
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
                // WHY: as for the other row kinds: a row with other definitions than the first row's is read by its own (readRow),
                // not converted by the first row's column type (a bigint read as a time's nanoseconds) nor read from the first of
                // several columns.
                if (row.getColumnDefinitions() != columnDefinitions) {
                    return readRow(row, rowClass);
                }

                final Object value = row.getObject(0);
                // Codec results may vary by row. In particular, NULL still needs the target's default after an
                // assignable Optional-like value; caching the first value's assignability bypassed that conversion.
                return rowClass.isInstance(value) ? (T) value : decodeValue(value, rowClass, columnDefinitions, 0);
            };
        } else {
            throw new IllegalArgumentException("Column count must be 1 to map a row to the single-value type: " + ClassUtil.getCanonicalClassName(rowClass)
                    + ", but the row has " + columnCount + " columns");
        }

        return mapper;
    }

    /**
     * Gets a single entity matching the specified condition, or {@code null} if none is found.
     *
     * <p>This method retrieves at most one entity matching the specified condition.
     * If no entity is found, it returns {@code null}. If multiple entities match,
     * it throws {@link DuplicateResultException}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = executor.gett(User.class,
     *     Arrays.asList("id", "name", "email"),
     *     Filters.eq("id", userId)); // returns the single matching User, or null if none matched
     *
     * // If more than one row matches the condition:
     * executor.gett(User.class, null, Filters.eq("status", "active")); // throws DuplicateResultException when >1 match
     * }</pre>
     *
     * @param <T> the entity type
     * @param targetClass the entity class
     * @param selectPropNames the property names to select, or {@code null} to select all entity properties
     * @param whereClause the WHERE condition
     * @return an instance of {@code targetClass} populated with data from the single matching row,
     *         or {@code null} when no row matches
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, the selected properties cannot be mapped,
     *         {@code whereClause} contains a relation unsupported by CQL,
     *         or a condition value is rejected when converted to its column's type (see <i>Number Conversion</i> and <i>Date,
     *         Timestamp, Inet and Blob Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws DuplicateResultException if multiple entities match the condition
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
     * A primitive {@code valueClass} receives its default value instead: {@code int.class}, for example,
     * yields {@code Nullable.of(0)}. A type whose default is not {@code null}, such as {@code Optional},
     * {@code Nullable} or {@code OptionalInt}, yields its empty value (for example, {@code Optional.class} yields
     * {@code Nullable.of(Optional.empty())}). Use {@code Integer.class} to preserve a {@code NULL} integer value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Nullable<Long> count = executor.queryForSingleValue(Long.class,
     *     "SELECT count(*) FROM users WHERE status = ?", "active"); // present Nullable holding the count
     *
     * Nullable<BigDecimal> maxSalary = executor.queryForSingleValue(
     *     BigDecimal.class, "SELECT max(salary) FROM employees WHERE department = ?", "engineering"); // present Nullable (value may be null if no aggregate)
     *
     * // No rows matched -> Nullable.empty()
     * Nullable<String> email = executor.queryForSingleValue(
     *     String.class, "SELECT email FROM users WHERE id = ?", unknownId); // returns Nullable.empty() when no row matches
     *
     * // Row matched but column is NULL -> present-but-null (NOT empty)
     * Nullable<String> nick = executor.queryForSingleValue(
     *     String.class, "SELECT nickname FROM users WHERE id = ?", userId); // Nullable.of(null) when the row exists but column is NULL
     *
     * // For a matched row whose age is NULL, primitive and wrapper targets differ:
     * executor.queryForSingleValue(int.class, "SELECT age FROM users WHERE id = ?", userId);     // Nullable.of(0)
     * executor.queryForSingleValue(Integer.class, "SELECT age FROM users WHERE id = ?", userId); // Nullable.of(null)
     * }</pre>
     *
     * @param <V> the type of the single result value to be returned
     * @param valueClass the Java class the column value is converted to (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Nullable<V>} holding the converted column value when a row is returned;
     *         a {@code NULL} column yields the default value of {@code valueClass} (the primitive default, an empty
     *         value for Optional/Nullable/OptionalInt-like types, or {@code null} for wrappers and other reference
     *         types); {@code Nullable.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type (see <i>Number Conversion</i> and <i>Date, Timestamp, Inet and Blob
     *         Conversion</i> in the class documentation)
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
        // executor binds its own parameters as usual. Same rule as the 4.x executor.
        return row == null ? (Nullable<V>) Nullable.empty() : Nullable.of(withoutPositionalSpParameters(() -> readFirstColumn(row, valueClass)));
    }

    /**
     * Executes the given CQL query and returns the first column of the first row converted to
     * {@code valueClass}, wrapped in an {@link Optional} that is guaranteed to be non-null when present.
     *
     * <p>Only the first column of the first row of the {@code ResultSet} is read; remaining rows and
     * columns are ignored. Parameters bind as described under <i>Parameter Binding</i> in {@link CassandraExecutorBase}.</p>
     *
     * <p><b>Empty vs. present semantics:</b> {@code Optional.empty()} is returned <i>only</i> when the
     * query produces no rows. When a row is returned, the column value is wrapped in the
     * {@code Optional} via {@link Optional#of(Object)} after conversion. A {@code NULL} column maps to the default
     * value of {@code valueClass}: the primitive default for a primitive class token (for example, {@code int.class}
     * yields {@code Optional.of(0)}), an empty value for a type whose default is not {@code null} such as
     * {@code Optional}, {@code Nullable} or {@code OptionalInt} (for example, {@code Optional.class} yields
     * {@code Optional.of(Optional.empty())}), and {@code null} for a wrapper or other reference type, which causes
     * {@link NullPointerException}.
     * Use {@link #queryForSingleValue(Class, String, Object...)} (which returns {@link Nullable})
     * with a wrapper or other reference target whose default is {@code null} (not an {@code Optional}-like type) to preserve {@code NULL}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Optional<String> email = executor.queryForSingleNonNull(String.class,
     *     "SELECT email FROM users WHERE id = ?", userId); // present Optional holding the email
     *
     * // No rows matched -> Optional.empty()
     * Optional<String> none = executor.queryForSingleNonNull(String.class,
     *     "SELECT email FROM users WHERE id = ?", unknownId); // returns Optional.empty() when no row matches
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
     * @return a <i>present</i> {@code Optional<V>} holding the converted non-null value, including the primitive
     *         default for a {@code NULL} column and primitive target; {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code valueClass} or {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type (see <i>Number Conversion</i> and <i>Date, Timestamp, Inet and Blob
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if preparing, binding, executing, or fetching the CQL fails; or a returned column cannot
     *         be converted to the requested Java type or assigned to a mapped bean property
     * @throws NullPointerException if a row is returned but the converted column value is {@code null},
     *         as for a {@code NULL} column and a wrapper or other reference target
     * @see #queryForSingleValue(Class, String, Object...)
     */
    @Override
    public <V> Optional<V> queryForSingleNonNull(final Class<V> valueClass, final String query, final Object... parameters)
            throws IllegalArgumentException, RuntimeException, NullPointerException {
        N.checkArgNotNull(valueClass, cs.valueClass);

        final ResultSet resultSet = execute(query, parameters);
        final Row row = resultSet.one();

        // Mapped outside the positional-SP scope (see queryForSingleValue).
        return row == null ? (Optional<V>) Optional.empty() : Optional.of(withoutPositionalSpParameters(() -> readFirstColumn(row, valueClass)));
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
     * <li><strong>Array class:</strong> Results mapped to {@code Object[]} or typed object arrays such as {@code String[]};
     *     a primitive array class such as {@code long[]} is a single-value type, filled from a one-column row's value</li>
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
     * Optional<Object[]> stats = executor.findFirst(Object[].class,
     *     "SELECT count(*), max(created_at) FROM events WHERE type = ?", "login"); // present Optional holding an Object[] of the columns
     * }</pre>
     *
     * @param <T> the type to map the result row to
     * @param targetClass an entity class with getter/setter methods, {@code Map.class}, a collection, an array class, a raw-row
     *        class ({@code Row}, {@code Object}, ...), or a single-value type (must not be {@code null})
     * @param query the parameterized CQL query (or {@link CqlMapper} query ID)
     * @param parameters the parameter values to bind
     * @return a <i>present</i> {@code Optional<T>} holding the first mapped row when at least one row is
     *         returned; {@code Optional.empty()} when the query returns no rows
     * @throws IllegalArgumentException if {@code targetClass} or {@code query} is {@code null}, the CQL contains malformed or mixed parameter
     *         markers, the supplied parameter count or names do not match the prepared statement, a parameter value is rejected when
     *         converted to its column's type (see <i>Number Conversion</i> and <i>Date, Timestamp, Inet and Blob Conversion</i> in the
     *         class documentation), {@code targetClass} is a single-value type but the first row does not have exactly one column, or a
     *         map or collection {@code targetClass} rejects a column value (a {@code NULL} column in a {@code ConcurrentHashMap} or an
     *         {@code ArrayBlockingQueue}, or values a {@code TreeSet} cannot compare, for example)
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
        return row == null ? (Optional<T>) Optional.empty() : Optional.of(withoutPositionalSpParameters(() -> readRow(row, targetClass)));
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
     * // Custom DTO mapping
     * try (Stream<UserDTO> stream = executor.stream(
     *     "SELECT * FROM users WHERE department = ?",
     *     (columns, row) -> new UserDTO(
     *         row.getUUID("id"),
     *         row.getString("name"),
     *         row.getString("email")
     *     ),
     *     "engineering")) {
     *
     *     stream.filter(user -> user.getEmail().endsWith("@company.com"))
     *           .forEach(System.out::println);
     * }
     *
     * // Dynamic column mapping based on column definitions
     * try (Stream<Map<String, Object>> stream = executor.stream(
     *     "SELECT * FROM dynamic_table WHERE type = ?",
     *     (columns, row) -> {
     *         Map<String, Object> map = new HashMap<>();
     *         for (int i = 0; i < columns.size(); i++) {
     *             String colName = columns.getName(i);
     *             map.put(colName, row.getObject(i));
     *         }
     *         return map;
     *     },
     *     "config")) {
     *
     *     long count = stream.filter(map -> map.containsKey("enabled")).count();
     *     System.out.println("Enabled configs: " + count);
     * }
     *
     * // Complex transformation with null handling
     * try (Stream<UserSummary> stream = executor.stream(
     *     "SELECT id, first_name, last_name, email, created_at FROM users",
     *     (columns, row) -> {
     *         String firstName = row.getString("first_name");
     *         String lastName = row.getString("last_name");
     *         String fullName = firstName + " " + (lastName != null ? lastName : "");
     *         return new UserSummary(row.getUUID("id"), fullName.trim(), row.getString("email"));
     *     })) {
     *
     *     List<UserSummary> summaries = stream.collect(Collectors.toList());
     * }
     * }</pre>
     *
     * @param <T> the result type
     * @param query the CQL query to execute
     * @param rowMapper function to convert column definitions and rows to result objects
     * @param parameters the query parameters
     * @return a Stream of mapped results
     * @throws IllegalArgumentException if {@code query} or {@code rowMapper} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type (see <i>Number Conversion</i> and <i>Date, Timestamp, Inet and Blob
     *         Conversion</i> in the class documentation)
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    public <T> Stream<T> stream(final String query, final BiFunction<ColumnDefinitions, Row, T> rowMapper, final Object... parameters)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(query, cs.query);
        N.checkArgNotNull(rowMapper, cs.rowMapper);

        return Stream.of(execute(query, parameters).iterator()).map(createRowMapper(rowMapper));
    }

    /**
     * Creates a stream of results from a statement with custom row mapping.
     *
     * <p>This method returns a Stream that lazily fetches and maps rows using
     * the provided row mapper function. The statement can be pre-configured with
     * specific settings like consistency level and fetch size.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Statement stmt = new SimpleStatement("SELECT * FROM large_table")
     *     .setFetchSize(5000)
     *     .setConsistencyLevel(ConsistencyLevel.ONE);
     *
     * try (Stream<Row> stream = executor.stream(stmt, (columns, row) -> row)) {
     *
     *     long count = stream.filter(row -> !row.isNull("id")).count();
     *     System.out.println("Rows with an id: " + count);
     * }
     * }</pre>
     *
     * @param <T> the result type
     * @param statement the statement to execute
     * @param rowMapper function to convert column definitions and rows to result objects
     * @return a Stream of mapped results
     * @throws IllegalArgumentException if {@code statement} or {@code rowMapper} is {@code null}
     * @throws RuntimeException if the session is closed or the driver rejects request submission or statement execution
     */
    public <T> Stream<T> stream(final Statement statement, final BiFunction<ColumnDefinitions, Row, T> rowMapper)
            throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(statement, cs.statement);
        N.checkArgNotNull(rowMapper, cs.rowMapper);

        return Stream.of(execute(statement).iterator()).map(createRowMapper(rowMapper));
    }

    /**
     * Executes a CQL query without parameters and returns the raw ResultSet.
     *
     * <p>This method prepares and executes a CQL statement, applying any configured
     * statement settings. CQL text no longer than {@code POOLABLE_LENGTH} characters is prepared
     * once and its {@code PreparedStatement} is cached and reused; longer text is prepared on every call.
     * A fresh {@code BoundStatement} is created for every execution.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Simple SELECT query
     * ResultSet rs = executor.execute("SELECT * FROM users");
     * for (Row row : rs) {
     *     System.out.println(row.getString("name"));
     * }
     *
     * // DDL statement
     * executor.execute("CREATE TABLE IF NOT EXISTS logs (id UUID PRIMARY KEY, message TEXT)");
     *
     * // Simple INSERT
     * executor.execute("INSERT INTO audit_log (id, timestamp) VALUES (uuid(), toTimestamp(now()))");
     * }</pre>
     *
     * @param query the CQL query to execute
     * @return the ResultSet containing query results
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, or the supplied parameter count or names do not match the prepared statement
     * @throws NoHostAvailableException if the driver cannot complete the request on any available host
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    @Override
    public ResultSet execute(final String query) throws IllegalArgumentException, NoHostAvailableException, RuntimeException {
        return session.execute(prepareStatement(query));
    }

    /**
     * Executes a parameterized CQL query and returns the raw ResultSet.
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
     * ResultSet rs = executor.execute(
     *     "SELECT * FROM users WHERE status = ? AND age > ?",
     *     "active", 18);
     *
     * // Array parameters
     * Object[] params = {"active", "engineering", 5};
     * ResultSet users = executor.execute(
     *     "SELECT * FROM users WHERE status = ? AND department = ? AND experience_years > ?",
     *     params);
     *
     * // Entity as parameter source
     * User searchParams = new User();
     * searchParams.setStatus("active");
     * searchParams.setDepartment("engineering");
     * ResultSet rs2 = executor.execute(
     *     "SELECT * FROM users WHERE status = ? AND department = ?",
     *     searchParams);
     *
     * // Collection parameters
     * List<Object> paramList = Arrays.asList(userId, "active");
     * ResultSet result = executor.execute(
     *     "SELECT * FROM user_sessions WHERE user_id = ? AND status = ?",
     *     paramList);
     * }</pre>
     *
     * @param query the CQL query with parameter placeholders
     * @param parameters the query parameters
     * @return the ResultSet containing query results
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type (see <i>Number Conversion</i> and <i>Date, Timestamp, Inet and Blob
     *         Conversion</i> in the class documentation)
     * @throws NoHostAvailableException if the driver cannot complete the request on any available host
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    @Override
    public ResultSet execute(final String query, final Object... parameters) throws IllegalArgumentException, NoHostAvailableException, RuntimeException {
        return session.execute(prepareStatement(query, parameters));
    }

    /**
     * Executes a CQL query with named parameters provided as a Map and returns the raw ResultSet.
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
     * String query = "SELECT * FROM users WHERE department = :dept AND status = :status AND age > :minAge";
     *
     * Map<String, Object> params = new HashMap<>();
     * params.put("dept", "engineering");
     * params.put("status", "active");
     * params.put("minAge", 18);
     *
     * ResultSet results = executor.execute(query, params);
     *
     * // Alternative using N.asMap utility
     * ResultSet results2 = executor.execute(
     *     "SELECT * FROM orders WHERE user_id = :userId AND status = :status",
     *     N.asMap("userId", UUID.fromString("123e4567-e89b-12d3-a456-426614174000"),
     *             "status", "pending"));
     *
     * // Complex query with multiple named parameters. Driver 3.x binds a CQL 'date'
     * // column to com.datastax.driver.core.LocalDate, which has no now()/minusDays():
     * // build the bounds from epoch milliseconds instead.
     * long today = System.currentTimeMillis();
     * Map<String, Object> searchParams = new HashMap<>();
     * searchParams.put("startDate", LocalDate.fromMillisSinceEpoch(today - 30L * 24 * 60 * 60 * 1000));
     * searchParams.put("endDate", LocalDate.fromMillisSinceEpoch(today));
     * searchParams.put("status", "completed");
     *
     * ResultSet recentOrders = executor.execute(
     *     "SELECT * FROM orders WHERE created_date >= :startDate AND created_date <= :endDate AND status = :status",
     *     searchParams);
     * }</pre>
     *
     * @param query the CQL query with named parameter placeholders
     * @param parameters the query parameters
     * @return the ResultSet containing query results
     * @throws IllegalArgumentException if {@code query} is {@code null}, the CQL contains malformed or mixed
     *         parameter markers, the supplied parameter count or names do not match the prepared statement, or a parameter value is
     *         rejected when converted to its column's type (see <i>Number Conversion</i> and <i>Date, Timestamp, Inet and Blob
     *         Conversion</i> in the class documentation)
     * @throws NoHostAvailableException if the driver cannot complete the request on any available host
     * @throws RuntimeException if the driver rejects CQL or a bound value, the session is closed, or preparing,
     *         executing, or fetching the query fails
     */
    @Override
    public ResultSet execute(final String query, final Map<String, Object> parameters)
            throws IllegalArgumentException, NoHostAvailableException, RuntimeException {
        return session.execute(prepareStatement(query, parameters));
    }

    /**
     * Executes a pre-configured CQL Statement and returns the raw ResultSet.
     *
     * <p>This method executes any type of Cassandra Statement object from Driver 3.x, including
     * SimpleStatement, BoundStatement, or BatchStatement. This provides maximum
     * flexibility when you need fine-grained control over statement configuration
     * such as consistency levels, timeouts, or retry policies.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Execute a simple statement with custom settings
     * Statement simpleStmt = new SimpleStatement("SELECT * FROM users WHERE token(id) > token(?)", lastId)
     *     .setConsistencyLevel(ConsistencyLevel.QUORUM)
     *     .setFetchSize(5000);
     * ResultSet rs = executor.execute(simpleStmt);
     *
     * // Execute a prepared statement with custom settings
     * PreparedStatement preparedStatement = session.prepare(
     *     "INSERT INTO users (id, name, email) VALUES (?, ?, ?)");
     *
     * BoundStatement boundStatement = preparedStatement
     *     .bind(UUID.randomUUID(), "John Doe", "john@example.com");
     * boundStatement.setConsistencyLevel(ConsistencyLevel.QUORUM)
     *     .setReadTimeoutMillis(10000);
     *
     * ResultSet result = executor.execute(boundStatement);
     *
     * // Execute a batch statement
     * BatchStatement batch = new BatchStatement(BatchStatement.Type.LOGGED);
     * batch.add(new SimpleStatement("INSERT INTO users (id, name) VALUES (?, ?)", uuid1, "Alice"));
     * batch.add(new SimpleStatement("INSERT INTO users (id, name) VALUES (?, ?)", uuid2, "Bob"));
     * batch.add(new SimpleStatement("UPDATE users SET email = ? WHERE id = ?", "alice@example.com", uuid1));
     * executor.execute(batch);   // counter updates cannot share a batch with these writes: use BatchStatement.Type.COUNTER
     *
     * // Execute with retry policy
     * Statement stmtWithRetry = new SimpleStatement("SELECT * FROM critical_data WHERE id = ?", dataId)
     *     .setRetryPolicy(DefaultRetryPolicy.INSTANCE);
     * ResultSet criticalData = executor.execute(stmtWithRetry);
     * }</pre>
     *
     * @param statement the configured CQL Statement to execute
     * @return the ResultSet containing execution results
     * @throws IllegalArgumentException if {@code statement} is {@code null}
     * @throws NoHostAvailableException if the driver cannot complete the request on any available host
     * @throws RuntimeException if the session is closed or the driver rejects request submission or statement execution
     */
    @Override
    public ResultSet execute(final Statement statement) throws IllegalArgumentException, NoHostAvailableException, RuntimeException {
        N.checkArgNotNull(statement, cs.statement);

        return session.execute(statement);
    }

    /**
     * Closes the executor and releases all associated resources.
     *
     * <p>This method closes, in order: the underlying Cassandra {@link Session}, the
     * {@link Cluster}, and the prepared-statement pool. Sessions
     * and clusters already closed are skipped. After calling this method, the executor
     * instance must not be used for any further operations.</p>
     *
     * <p><strong>Note:</strong> closing the executor closes the {@code Session} and
     * {@code Cluster} that were supplied at construction time, so do not share those
     * resources with other components if you intend to call this method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CassandraExecutor executor = new CassandraExecutor(session);
     * try {
     *     // Perform database operations
     * } finally {
     *     executor.close();   // Closes the session, cluster, and prepared-statement pool
     * }
     * }</pre>
     *
     * @throws RuntimeException if the driver fails to close the session or the cluster; the remaining resources,
     *         including the prepared-statement pool, are still closed, and the first failure is thrown with any later
     *         one added to it as a suppressed exception
     */
    public void close() throws RuntimeException {
        // WHY (2026-10-27): nested finally blocks let a cluster (or pool) close failure replace a session close failure, which was
        // lost. Every resource is still closed after an earlier failure; the first failure is thrown, the later ones suppressed.
        Throwable failure = null;

        try {
            if (!session.isClosed()) {
                session.close();
            }
        } catch (final RuntimeException | Error e) {
            failure = e;
        }

        try {
            if (!cluster.isClosed()) {
                cluster.close();
            }
        } catch (final RuntimeException | Error e) {
            failure = addCloseFailure(failure, e);
        }

        try {
            preparedStatementPool.close();
        } catch (final RuntimeException | Error e) {
            failure = addCloseFailure(failure, e);
        }

        if (failure instanceof final Error error) {
            throw error;
        } else if (failure != null) {
            throw (RuntimeException) failure;
        }
    }

    // The first close failure, with a later distinct one added to it as suppressed.
    private static Throwable addCloseFailure(final Throwable failure, final Throwable next) {
        if (failure == null) {
            return next;
        }

        if (failure != next) {
            failure.addSuppressed(next);
        }

        return failure;
    }

    /**
     * Builds a {@link BatchStatement} containing one {@code INSERT} per entity.
     *
     * <p>Each element of {@code entities} is converted to a parameterized INSERT via
     * {@code prepareInsert(entity)} and added to a new batch of the given {@code type}.
     * The batch is not executed by this method.</p>
     *
     * @param entities the entities to insert; must be non-null, non-empty, and contain no {@code null}
     * @param type the batch type ({@link BatchStatement.Type#LOGGED}, {@code UNLOGGED}, or {@code COUNTER});
     *        {@code null} is treated as {@code LOGGED} by {@link #prepareBatchStatement(BatchStatement.Type)}
     * @return a populated {@link BatchStatement} ready for execution
     * @throws IllegalArgumentException if {@code entities} is null, empty, or contains a {@code null} element, or an
     *         entity is not a supported bean or exposes no insertable properties, or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, text for a {@code blob} column
     *         that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchInsertStatement(final Collection<?> entities, final BatchStatement.Type type)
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
     * and added to a new batch of the given {@code type}. This overload is intended for
     * dynamic data where entity instances are not available.</p>
     *
     * @param targetClass the entity class whose table/columns are targeted
     * @param propsList property-name &rarr; value maps, one per INSERT;
     *        must be non-null, non-empty, and contain no {@code null} elements
     * @param type the batch type; {@code null} is treated as {@link BatchStatement.Type#LOGGED}
     * @return a populated {@link BatchStatement} ready for execution
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}, {@code propsList} is null, empty, or
     *         contains a {@code null} element, or a map in {@code propsList} is empty, or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, text for a {@code blob} column
     *         that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchInsertStatement(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList,
            final BatchStatement.Type type) throws IllegalArgumentException, RuntimeException, IllegalStateException {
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
     * @param type the batch type; {@code null} is treated as {@link BatchStatement.Type#LOGGED}
     * @return a populated {@link BatchStatement} ready for execution
     * @throws IllegalArgumentException if {@code entities} is null or empty or contains a {@code null} element,
     *         if {@code propNamesToUpdate} is null or empty, if an entity's class is not a bean class, if
     *         {@code propNamesToUpdate} contains a key property, if an entity has no declared key or a null/empty
     *         key value, or if a name in {@code propNamesToUpdate} is not a property of an entity's class, or a value is rejected when
     *         it is bound (see {@link #prepareStatement(String, Object...)}: a conversion that would change a number, text for a
     *         {@code blob} column that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchUpdateStatement(final Collection<?> entities, final Collection<String> propNamesToUpdate,
            final BatchStatement.Type type) throws IllegalArgumentException, RuntimeException, IllegalStateException {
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
     * @param type the batch type; {@code null} is treated as {@link BatchStatement.Type#LOGGED}
     * @return a populated {@link BatchStatement} ready for execution
     * @throws IllegalArgumentException if {@code targetClass} is {@code null}; {@code propsList} is null, empty, or
     *         contains a {@code null} element; {@code targetClass} declares no key; or a map lacks a key value, has a
     *         null/empty key value, or has no non-key property; or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, text for a {@code blob} column
     *         that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchUpdateStatement(final Class<?> targetClass, final Collection<? extends Map<String, Object>> propsList,
            final BatchStatement.Type type) throws IllegalArgumentException, RuntimeException, IllegalStateException {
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
    // with one list or map column to write, e.g. a String[] for a list<text> column) had that value unpacked as the parameter
    // container instead of bound to its column ("Too many parameters"); and every statement was parsed and its prepared statement
    // looked up again. SP parameters already correspond 1-to-1 to the generated markers: they are bound positionally
    // (bindPositionalSpStatement), and the parsed CQL, PreparedStatement and variable definitions are reused across consecutive
    // statements of the same template. Same rule as the 4.x executor.
    private BatchStatement buildPositionalSpBatch(final List<SP> statements, final BatchStatement.Type type) {
        final BatchStatement stmt = prepareBatchStatement(type);
        String lastQuery = null;
        PreparedStatement lastPreStmt = null;
        ColumnDefinitions lastColDefs = null;

        for (final SP cp : statements) {
            final String query = cp.query();

            // Reuse the parsed CQL, PreparedStatement, and ColumnDefinitions across consecutive identical generated templates.
            if (!query.equals(lastQuery)) {
                final ParsedCql parseCql = parseCql(query);
                lastPreStmt = getOrPrepareStatement(parseCql.parameterizedCql());
                lastColDefs = lastPreStmt.getVariables();
                lastQuery = query;
            }

            stmt.add(bindPositionalSpStatement(lastPreStmt, lastColDefs, query, cp.parameters().toArray()));
        }

        return stmt;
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
            final DataType colType = columnDefinitions.getType(i);
            final Class<?> javaClazz = namedDataType.get(colType.getName().name());

            if (values[i] == null) {
                // Keep explicit nulls as null.
                continue;
            }

            values[i] = toStructBindValue(colType, values[i], columnDefinitions, null, i);

            if (javaClazz == null || javaClazz.isAssignableFrom(values[i].getClass()) || acceptsBindValue(colType, values[i])) {
                // Accepted directly without conversion.
            } else {
                values[i] = toParameterValue(values[i], javaClazz, colType, columnDefinitions, null, i);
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
     * @param type the batch type; {@code null} is treated as {@link BatchStatement.Type#LOGGED}
     * @return a populated {@link BatchStatement} ready for execution
     * @throws IllegalArgumentException if {@code query} is {@code null}; {@code parametersList} is null, empty, or
     *         contains a {@code null} element; the CQL contains malformed or mixed parameter markers; an element's
     *         values do not match the prepared statement's parameter count or names; or a value is rejected when it is bound (see
     *         {@link #prepareStatement(String, Object...)}: a conversion that would change a number, text for a {@code blob} column
     *         that is not valid base64, a value a UDT field rejects)
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for it or for a
     *         {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare a generated statement or rejects a bound value
     * @throws IllegalStateException if more than 65,535 statements are added, the driver's batch-size limit
     */
    @Override
    protected BatchStatement prepareBatchUpdateStatement(final String query, final Collection<?> parametersList, final BatchStatement.Type type)
            throws IllegalArgumentException, RuntimeException, IllegalStateException {
        N.checkArgNotNull(query, cs.query);
        N.checkArgument(N.notEmpty(parametersList), "'parametersList' can't be null or empty.");
        N.checkElementNotNull(parametersList);

        // The query is the same for every element: it is parsed and its prepared statement looked up once (earlier versions did both again
        // per element through prepareStatement(query, params)); each element is still bound by bindStatement, with
        // prepareStatement's Object[]/Collection/Map/bean parameter handling.
        final ParsedCql parseCql = parseCql(query);
        final PreparedStatement preStmt = getOrPrepareStatement(parseCql.parameterizedCql());
        final ColumnDefinitions columnDefinitions = preStmt.getVariables();
        final BatchStatement stmt = prepareBatchStatement(type);

        for (final Object params : parametersList) {
            stmt.add(bindStatement(query, parseCql, preStmt, columnDefinitions, params));
        }

        return stmt;
    }

    /**
     * Creates a new, empty {@link BatchStatement} of the given type and applies this
     * executor's {@link StatementSettings} via {@link #configStatement(Statement)}.
     *
     * @param type the batch type ({@link BatchStatement.Type#LOGGED}, {@code UNLOGGED}, or {@code COUNTER});
     *        {@code null} is treated as {@code LOGGED}
     * @return a configured, empty {@link BatchStatement}
     * @throws IllegalArgumentException if the configured serial consistency is not SERIAL or LOCAL_SERIAL, or the configured read timeout is
     *         negative
     */
    @Override
    protected BatchStatement prepareBatchStatement(final BatchStatement.Type type) throws IllegalArgumentException {
        final BatchStatement stmt = new BatchStatement(type == null ? BatchStatement.Type.LOGGED : type);

        configStatement(stmt);

        return stmt;
    }

    /**
     * Returns an executable {@link Statement} for a parameterless CQL query.
     *
     * <p>For queries no longer than {@link #POOLABLE_LENGTH} characters, the
     * {@link PreparedStatement} is cached by resolved CQL text. A fresh {@link BoundStatement}
     * is created for every call because Driver 3.x bound statements are mutable and must not
     * be shared between concurrent operations.</p>
     *
     * @param query the CQL query to prepare; must be non-null
     * @return an executable {@link Statement}
     * @throws IllegalArgumentException if {@code query} is {@code null}, an unmapped query contains malformed or
     *         mixed parameter markers, or the resolved query contains bind markers
     * @throws RuntimeException if the driver fails to prepare the resolved CQL or the session is closed
     */
    @Override
    protected Statement prepareStatement(final String query) throws IllegalArgumentException, RuntimeException {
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
     * Returns an executable {@link Statement} for the given CQL query with parameters bound.
     *
     * <p>Parameters can be supplied in several forms:</p>
     * <ul>
     *   <li>Positional values matching {@code ?} placeholders</li>
     *   <li>A single {@code Object[]} or {@link Collection} containing all positional values</li>
     *   <li>A single {@link Map} (named parameters: keys match {@code :name} placeholders or
     *       the column names of the prepared statement variables)</li>
     *   <li>A single bean instance (named parameters resolved via the bean's properties, read through their getters or, for a
     *       property backed only by a public field, that field, and matched by property
     *       name or by the column name declared with {@code @Column}; a name that names a field-only property, such as
     *       {@code isActive}, or is its {@code @Column} name reads that field even when a getter-backed property answers it only
     *       through a get/set/is/has-prefixed spelling (or, for a name naming the field-only property exactly, such as {@code ID}
     *       beside {@code getId()} or {@code url} beside {@code getURL()}, only by ignoring case), while a
     *       getter-backed property is not matched through an {@code @JsonXmlField} name or alias, so such a name is a
     *       missing parameter). A single value of a type that abacus handles
     *       as a value although it has getters and setters (e.g. a {@code Calendar} or {@code ByteBuffer}) is one
     *       positional value, not a bean.</li>
     * </ul>
     * <p>A codec registered for a scalar or bean value takes precedence over expanding bean properties or
     * coercing it to the column's default Java type. Positional collections and named maps retain their
     * usual parameter-container behavior; in particular, a Map keyed by the name of a query's single named
     * marker is always read as the named-parameter container, even when that marker's column is itself a map
     * type. A single {@link Map} for a query's single positional {@code ?} marker that contains the marker's column name as a key
     * is treated as the named-parameter container (its value under that key is bound), unless the column's codec, or for a
     * {@code map} column a codec registered for its type and the Map, accepts the whole Map as the column value; a Map without
     * that name (or without the name of a single named marker) is bound whole when its class or a registered codec makes it the
     * column value, and, for a UDT column, is written as that UDT when it has an entry named after one of the UDT's fields (a
     * Map naming neither the marker nor a field is a named-parameter container missing its parameter). A single
     * {@link Collection} of one element for a single marker is unwrapped to that element only
     * when the column's codec does not accept the whole Collection (so a {@code List.of(List.of(1, 2))} for a {@code list<int>}
     * column binds {@code [1, 2]}, and a {@code List.of(1, 2)} binds the list itself). Parameters generated by {@code SP}
     * (a condition such as {@code Filters.eq("tags", ...)} in {@code delete}/{@code update}/{@code find}) are positional column
     * values and are never unpacked as a container. A single empty map, collection, or array supplies no values, so it is
     * accepted for a query without bind markers.</p>
     *
     * <p>A value (a collection, map or array among the unpacked values included) that neither the column's codec nor a codec
     * registered for the column type and the value accepts is coerced to the column's declared Java type using
     * {@code N.convert(...)} where applicable; a value the conversion rejects is bound unchanged, and the
     * driver then fails with a {@link CodecNotFoundException}. An array, or a collection of another kind (a {@code Set} for a
     * {@code list} column), bound to a {@code list} or {@code set} column is given, like any other value, to the codec the
     * registry selects for the column type and the value (whichever other codecs are registered for the same CQL type), and is
     * converted into the column's collection only when no registered codec accepts it. A value already of the column's
     * Java class ({@code List}, {@code Set} or {@code Map} for a collection column) is bound unchanged, its elements included, so
     * one whose elements do not fit the column ({@code List.of(1L, 2L)} for a {@code list<int>} column) fails in the driver with
     * a {@code CodecNotFoundException}, except a UDT's field map: a {@code Map} for a UDT column, and each {@code Map} among the
     * elements, keys and values for the UDTs of a {@code list}, {@code set} or {@code map} column, that no codec accepts and
     * that has an entry named after at least one of the UDT's fields is written as that UDT, each field from the entry named
     * exactly after it (case-sensitively) and {@code null} without one, its other entries being ignored (the form a UDT column
     * read into a {@code Map<String, Object>} property has, so such an entity is written back; a {@code Map} for a nested UDT
     * field of such a {@code Map} takes the same rule, and the date/time values for the {@code time}
     * elements, keys and values of such a collection are written as their time of day). A {@code Map} naming no field of the
     * UDT, an empty one included, is not converted: for the column (or an element, key or value of its collection) it is bound
     * unchanged and the driver rejects it, and for a nested UDT field, at any depth, the bind fails with a
     * {@code CodecNotFoundException} naming the parameter and the field (a UDT of {@code null} fields is written from a
     * {@code Map} with a field mapped to {@code null}). A value of the wrong type for its field fails
     * with a {@code CodecNotFoundException}, and text that is not base64 for a {@code blob} field with an
     * {@code IllegalArgumentException}, each naming the parameter and the field by its path from the column's UDT
     * ({@code inn.street}). The field maps (or times of day) for a {@code list} column (or field) are written as a list of as many
     * values, also when given in a {@code Set}; for a {@code set} the values they write are a set (equal ones are one element), and
     * two {@code map} keys written as the same value are rejected with an {@code IllegalArgumentException} naming the parameter, as
     * one entry would be lost. A conversion that would change a number is
     * rejected (see
     * <i>Number Conversion</i> in the class documentation): a number with a fractional part (such as a {@code Double},
     * {@code Float}, {@code BigDecimal} or {@code Fraction}) for an integer column, a finite number beyond the range of a
     * {@code float} or {@code double} column, and a number for a {@code timestamp} column (epoch milliseconds) that is not a whole
     * number within the {@code long} range. A {@code String}, {@code StringBuilder} or
     * {@code StringBuffer} bound to a {@code blob} column is decoded as base64, and any other value of a JDK or abacus class for it except a
     * {@code byte[]} is bound unchanged (a value of an application class is converted, so a converter registered for its class with
     * {@code N.registerConverter} applies, unless the conversion yields a buffer with bytes before its position and none after it,
     * which has no content to bind); an empty
     * {@code Optional}-like value for it is bound as {@code null}. A present {@code Optional}-like value for any column is bound as its
     * content would be, so a codec registered for the content's class applies and a wrapped number is checked like a bare one. An
     * {@link InetAddress} bound to a {@code text} column is
     * its host address (for example {@code "127.0.0.1"}). A date/time value bound to a {@code time} column
     * (a {@link LocalTime}, {@code OffsetTime}, {@code LocalDateTime}, {@code OffsetDateTime}, {@code ZonedDateTime},
     * {@code Instant}, {@link Date} such as {@code java.sql.Time}, or {@code Calendar}) is bound as its time of day in
     * nanoseconds: the value's own local time, or for an {@code Instant} the time in the current JVM default zone.
     * A {@code Date} uses the default zone captured when Abacus's {@link com.landawn.abacus.type.AbstractTemporalType}
     * is initialized; a {@code Calendar} uses its own zone. A registered codec accepting the value takes precedence.
     * Reading a time column into one of these types (a bean property, array element, or single-value target) yields that
     * time of day on 1970-01-01 in the current JVM default zone, or the time itself for a {@code LocalTime}. Reading it into a
     * text target (a {@code String}, {@code CharSequence}, {@code StringBuilder} or {@code StringBuffer}, alone, in an
     * {@code Optional}-like wrapper or as an element of a collection of text; also each time of a {@code list}, {@code set} or
     * {@code map} column read into text) yields the time's ISO text, for example {@code 01:02:03.123456789}, as the 4.x
     * executor reads it, and that text bound to a {@code time} column is the time it denotes (the text of a nanosecond count
     * still binds as that count); a numeric or untyped target ({@code Long}, {@code BigInteger}, {@code Object}) receives the
     * nanoseconds since midnight. If
     * {@code parameters} is empty the call is delegated to {@link #prepareStatement(String)}.
     * For queries no longer than {@link #POOLABLE_LENGTH} characters the underlying
     * {@link PreparedStatement} is cached by resolved CQL text and reused.</p>
     *
     * @param query the CQL query to prepare; must be non-null
     * @param parameters the parameters to bind, in one of the supported forms
     * @return an executable {@link Statement} with parameters bound
     * @throws IllegalArgumentException if {@code query} is {@code null}, an unmapped query contains malformed or
     *         mixed parameter markers, a required parameter is missing, a named parameter cannot be resolved,
     *         the number of positional values does not exactly match the prepared statement, a value's conversion to its
     *         column's type would change the number, text for a {@code blob} column (or UDT field) is not valid base64, or two
     *         keys of a {@code map} are written as the same value
     * @throws ArithmeticException if a value is out of the range of its integer column, or is {@code NaN} or infinite for an integer
     *         or {@code decimal} column
     * @throws RuntimeException if the driver fails to prepare the resolved CQL or the session is closed, a bean
     *         property getter fails, or the driver rejects a bound value
     */
    @Override
    protected Statement prepareStatement(final String query, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(query, cs.query);

        if (N.isEmpty(parameters)) {
            return prepareStatement(query);
        }

        final ParsedCql parseCql = parseCql(query);
        final PreparedStatement preStmt = getOrPrepareStatement(parseCql.parameterizedCql());

        return bindStatement(query, parseCql, preStmt, preStmt.getVariables(), parameters);
    }

    private BoundStatement bindStatement(final String query, final ParsedCql parseCql, final PreparedStatement preStmt,
            final ColumnDefinitions columnDefinitions, final Object... parameters) throws IllegalArgumentException, RuntimeException {
        final int parameterCount = columnDefinitions.size();
        final boolean positionalSp = isPositionalSpParameters();
        DataType colType = null;
        Class<?> javaClazz = null;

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
                colType = columnDefinitions.getType(0);
                javaClazz = namedDataType.get(colType.getName().name());

                if (parameters[0] != null) {
                    // A UDT's field map (also among the elements of a collection for a column holding UDTs): see toStructBindValue.
                    final Object structValue = toStructBindValue(colType, parameters[0], columnDefinitions, namedParameters, 0);

                    if (structValue != parameters[0]) {
                        // WHY: not bound at once: the converted value still takes the conversion every positional SP value
                        // takes (a Set of field maps for a list column becomes the list, as among two or more SP parameters).
                        // Same rule as the 4.x executor.
                        return bindPositionalSpStatement(preStmt, columnDefinitions, query, new Object[] { structValue });
                    }
                }

                if (parameters[0] == null || javaClazz == null || javaClazz.isAssignableFrom(parameters[0].getClass())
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
                        colType = columnDefinitions.getType(0);
                        javaClazz = namedDataType.get(colType.getName().name());

                        // A Map without the marker's name is no named-parameter container: bound whole if the column's codec or
                        // a codec registered for it accepts it (WHY: as for a positional marker below). Same rule as the 4.x
                        // executor.
                        if (javaClazz == null || javaClazz.isAssignableFrom(m.getClass()) || acceptsBindValue(colType, m)) {
                            // The column value; Map keys and values for the UDTs of a map column are written as those UDTs.
                            return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                        } else if (isUdtFieldMap(colType, m)) {
                            // A UDT's field map for the marker's UDT column (see the positional marker below).
                            return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                        }
                    }
                } else {
                    colType = columnDefinitions.getType(0);
                    javaClazz = namedDataType.get(colType.getName().name());
                    final TypeCodec<Object> defaultCodec = codecRegistry == null ? null : codecRegistry.codecFor(colType);

                    // WHY: only the column's default codec was asked, so with a codec registered for the whole Map of a map
                    // column (a map<text, timestamp> column "ts" and a registered TypeCodec<Instant>) Map.of("ts", instant) was read
                    // as the named-parameter container and the Instant was bound, although a registered codec accepting the value
                    // takes precedence (and earlier versions bound the whole Map to a map column); and a Map with a null first
                    // value (Map {tags=null}) failed with NullPointerException in the codec's accepts (see codecAccepts). For a
                    // column of another type a Map keyed by its name stays the named-parameter container even when a codec
                    // registered for that type accepts any Map: named maps keep their container behavior. Same rule as the 4.x
                    // executor.
                    if ((defaultCodec != null && codecAccepts(defaultCodec, m)) || (javaClazz == Map.class && acceptsScalarCodec(colType, m))) {
                        return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                    }

                    final String col0Name = columnDefinitions.getName(0);
                    final boolean isMapParamContainer = col0Name != null && containsKeySafely(m, col0Name)
                            && (defaultCodec != null || javaClazz != Map.class || m.get(col0Name) instanceof Map);

                    // A Map that is no named-parameter container is the column value if its class or a registered codec says
                    // so (WHY: a Map without the column's name for a text column with a registered Map codec failed with
                    // "Missing required parameter"). Same rule as the 4.x executor.
                    if (!isMapParamContainer && (javaClazz == null || javaClazz.isAssignableFrom(m.getClass()) || acceptsBindValue(colType, m))) {
                        // The column value; Map keys and values for the UDTs of a map column are written as those UDTs.
                        return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                    } else if (!isMapParamContainer && isUdtFieldMap(colType, m)) {
                        // WHY: a UDT column read into a Map property is the UDT's field map, but the Map given back for the column's
                        // single marker was taken for a named-parameter container and failed with "Missing required parameter". A
                        // Map that is not keyed by the column's name and has an entry named after a field of the column's UDT is that
                        // UDT's field map: it is written as the UDT, as among two or more parameters (see toStructBindValue). A Map
                        // naming no field is no UDT value anywhere; here it stays a named-parameter container (and so fails as
                        // before, with "Missing required parameter"). Same rule as the 4.x executor.
                        return bind(preStmt, toStructBindValue(colType, m, columnDefinitions, namedParameters, 0));
                    }
                }
            } else {
                colType = columnDefinitions.getType(0);
                javaClazz = namedDataType.get(colType.getName().name());

                // A list, set or map column's Java type (List, Set, Map) does not decide here: it says nothing about the elements,
                // and a single Collection is either the column value or a one-value positional container, which the column's codec
                // decides below (List.of(List.of(1, 2)) for a list<int> column is the container of [1, 2], List.of(1, 2) the value).
                if (javaClazz != null && javaClazz != List.class && javaClazz != Set.class && javaClazz != Map.class
                        && javaClazz.isAssignableFrom(parameters[0].getClass())) {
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
                                || (javaClazz != null && javaClazz != List.class && javaClazz != Set.class && javaClazz != Map.class
                                        && javaClazz.isAssignableFrom(tmp.getClass()))
                                || (defaultCodec != null ? (codecAccepts(defaultCodec, tmp) || acceptsScalarCodec(colType, tmp))
                                        : (javaClazz == null || javaClazz.isAssignableFrom(tmp.getClass())))) {
                            return bind(preStmt, tmp);
                        }
                    }

                    if (javaClazz == null || javaClazz.isAssignableFrom(c.getClass())) {
                        // The column value; its Map elements for a column holding UDTs are written as those UDTs.
                        return bind(preStmt, toStructBindValue(colType, c, columnDefinitions, namedParameters, 0));
                    }
                } else if (javaClazz == null || acceptsParameter(colType, parameters[0])) {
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
                    parameterName = isCassandraNamedParameters ? columnDefinitions.getName(i) : namedParameters.get(i);

                    if (parameterName == null) {
                        throw new IllegalArgumentException("Parameter name at index " + i + " is null");
                    }

                    // WHY: the safe lookups: a Map that cannot hold String keys (a TreeMap of Integer keys, given for the single
                    // marker of a UDT column, whose field map it is not) failed with a bare ClassCastException from its own lookup;
                    // it holds no parameter of that name. Same rule as the 4.x executor.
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
                    parameterName = isCassandraNamedParameters ? columnDefinitions.getName(i) : namedParameters.get(i);

                    if (parameterName == null) {
                        throw new IllegalArgumentException("Parameter name at index " + i + " is null");
                    }

                    propGetMethod = Beans.getPropGetter(clazz, parameterName);
                    propName = null;

                    if (fieldOnlyPropInfoShadowedByGetterAlias(clazz, parameterName, propGetMethod) != null) {
                        // WHY: the getter lookup also accepts a get/set/is/has-prefixed spelling, so the marker ":isActive" bound the
                        // getter-backed property active (getActive()) instead of the field-only property isActive. Read the field-only
                        // property the bean's BeanInfo resolves the name to (the branch below). Same rule as the 4.x executor.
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
                            // property its @Column name maps to). Same rule as the 4.x executor.
                            propGetMethod = null;
                        }
                    }

                    if (propGetMethod != null) {
                        values[i] = ClassUtil.invokeMethod(entity, propGetMethod);
                    } else {
                        // WHY: a property backed only by a public field has no getter, so a bean of such properties (which abacus,
                        // insert/update and toEntity read through its BeanInfo) failed with "Missing required parameter". Resolve
                        // the name as toEntity resolves a column: the bean's own property names, then the @Column names. Same rule
                        // as the 4.x executor.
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
        // varargs array or as the single parameter), and storing a converted value (a Long for a bigint column, a Date for a
        // timestamp one, a List for a list column) into a clone of it failed with ArrayStoreException. Same rule as the 4.x executor.
        if (values == parameters || (!positionalSp && parameters.length == 1 && parameters[0] == values)) {
            values = java.util.Arrays.copyOf(values, values.length, Object[].class);
        }

        for (int i = 0; i < parameterCount; i++) {
            colType = columnDefinitions.getType(i);
            javaClazz = namedDataType.get(colType.getName().name());

            if (values[i] == null) {
                // Keep explicit nulls as null. The driver will bind or reject them according to the column type.
                continue;
            }

            // A UDT's field map (also among the elements of a collection for a column holding UDTs) is written as that UDT.
            values[i] = toStructBindValue(colType, values[i], columnDefinitions, namedParameters, i);

            if (javaClazz == null || javaClazz.isAssignableFrom(values[i].getClass()) || acceptsBindValue(colType, values[i])) {
                // continue;
            } else {
                // A value the conversion rejects is kept (the driver reports it); a lossy number conversion or invalid base64 text
                // for a blob column throws IllegalArgumentException naming the parameter.
                values[i] = toParameterValue(values[i], javaClazz, colType, columnDefinitions, namedParameters, i);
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
     * content, and other content is converted by these same rules;
     * content that conversion keeps unchanged (it has no form for the column) leaves the wrapper itself unchanged, so the driver
     * reports it. An empty wrapper is {@code null} for a {@code blob} (or custom-type) column and is converted as a whole for any
     * other column ({@code N.convert} gives {@code null} for a scalar column). A date/time value for a {@code time} column is its time
     * of day in nanoseconds (see {@link #toTimeOfDay(Object)}), and so is the ISO text of a time of day (see
     * {@link #timeOfDayOfText(Object)}); any other value is converted by {@link #toBindValue}.
     *
     * @throws IllegalArgumentException if the value or the wrapper's content cannot be bound without changing it (see
     *         {@link #toBindValue})
     * @throws ArithmeticException if the value or the wrapper's content is out of the range of its column (see {@link #toBindValue})
     * @throws RuntimeException if a codec lookup or the conversion fails otherwise
     */
    private Object toParameterValue(final Object value, final Class<?> javaClazz, final DataType colType, final ColumnDefinitions variables,
            final Map<Integer, String> namedParameters, final int index) throws IllegalArgumentException, ArithmeticException, RuntimeException {
        final Object content = wrappedValue(value);

        if (content == null) {
            // WHY: the blob rule binds a JDK or abacus value unchanged, which made an EMPTY Optional-like value
            // (Optional.empty(), Nullable.of(null), Holder.of(null), OptionalInt.empty(), ...) fail with CodecNotFoundException,
            // where N.convert had bound NULL, as it still does for an int or text column (an entity insert with an empty
            // Optional<ByteBuffer> or Nullable<byte[]> property, which reads back as empty).
            if (javaClazz == ByteBuffer.class) {
                return null;
            }
        } else if (content != NOT_A_WRAPPER) {
            // WHY: codec acceptance was checked only on the wrapper, and its content was converted by abacus rules
            // alone (N.convert for most columns, the blob rules for a blob column). So an Optional<Payload> was rejected for a blob or
            // custom-type column (CodecNotFoundException) even though a registered TypeCodec<Payload> accepts the Payload bound bare,
            // and for any other column it was silently stored in abacus's form (JSON or toString() text for a text column) instead
            // of the codec's; a wrapped number also skipped the lossy-number check (Optional.of(1.5) was bound to an int column as
            // 1), and a wrapped date/time value for a time column the time-of-day rule. Offer the content to the codecs first and
            // convert it by the same rules as a bare value. Same rule as the 4.x executor.
            // WHY: the content's UDT field maps are written as UDTs first, and the result is then offered and converted like any other
            // content, so a Set of field maps in a wrapper for a list column still becomes the list (it was returned as the Set).
            // Same rule as the 4.x executor.
            final Object structContent = toStructBindValue(colType, content, variables, namedParameters, index);

            if (javaClazz.isAssignableFrom(structContent.getClass()) || acceptsBindValue(colType, structContent)) {
                return structContent;
            }

            final Object bound = toParameterValue(structContent, javaClazz, colType, variables, namedParameters, index);

            return bound == content ? value : bound;
        }

        // A time column binds a Long of nanoseconds since midnight, but N.convert turns a date/time value (e.g. a java.sql.Time
        // or a LocalDateTime) into epoch milliseconds, which silently stored a wrong time of day, and it cannot convert a
        // LocalTime/OffsetTime at all. Such a value is bound as its time of day instead (a registered codec accepting it was
        // checked by the caller), and so is the ISO text of a time (see timeOfDayOfText).
        final LocalTime timeOfDay = colType.getName() != DataType.Name.TIME ? null
                : value instanceof CharSequence ? timeOfDayOfText(value) : toTimeOfDay(value);

        if (timeOfDay != null) {
            return timeOfDay.toNanoOfDay();
        }

        final Object bound = toBindValue(value, javaClazz, colType, variables, namedParameters, index);

        // WHY: an array, or a collection of another kind, of UDT field maps (an Object[] or a Set of Maps for a list<frozen<udt>>
        // column) becomes the column's collection only here, so its Maps are written as UDTs now. Only an array or a collection:
        // a Map for a list or set column is no collection of field maps (N.convert makes it the one element of a list, which was
        // then silently written as a list of one UDT); it stays bound as that list, which the driver rejects. Same rule as the
        // 4.x executor.
        return bound == value || !(value instanceof Collection || value instanceof Object[]) ? bound
                : toStructBindValue(colType, bound, variables, namedParameters, index);
    }

    /**
     * Returns the non-null bind value {@code value} of a column of CQL type {@code colType} in the form the driver encodes when it
     * is, or holds, a UDT's field map (the form a UDT column read into a {@code Map} property has, see
     * {@link #toStructValue(Type, Object)}): a {@code Map} for a UDT column that neither the column's codec nor a registered
     * codec accepts (see {@link #acceptsBindValue(DataType, Object)}), and a {@code Collection} or {@code Map} for a
     * {@code list}, {@code set} or {@code map} column holding a UDT that no codec accepts as it is, or that has both a
     * {@code Map} and another value where the column has a UDT, is converted by
     * {@link #toDriverStructValue(Object, DataType, CodecRegistry, boolean, boolean)} with its column rule: a {@code Map} is written as
     * the UDT only if it is the UDT's field map, that is, has an entry named exactly (case-sensitively) after at least one of
     * the UDT's fields; its other entries are ignored, and a field without an entry is {@code null} (the date/time values for
     * the {@code time} elements, keys and values of such a collection are written as their time of day). Any other value is
     * returned unchanged, including a {@code Map} that names no field of the UDT (an empty one too) and a {@code List} for a UDT
     * column, which the driver then rejects. A {@code Map} for a nested UDT field (at any depth) must name a field of its UDT too.
     *
     * @throws CodecNotFoundException if the value of a UDT field has no codec, or a {@code Map} for a nested UDT field names no
     *         field of it; the message names the parameter and the field (by its path, {@code inn.street})
     * @throws IllegalArgumentException if text for a {@code blob} UDT field is not valid base64, or two keys of a {@code map} are
     *         written as the same value (two field maps writing equal UDTs), which would lose an entry; the message names the
     *         parameter and, for a field, its path
     * @throws RuntimeException if a codec lookup fails or a field value cannot be set otherwise
     */
    private Object toStructBindValue(final DataType colType, final Object value, final ColumnDefinitions variables, final Map<Integer, String> namedParameters,
            final int index) throws RuntimeException {
        // WHY: a UDT column read into a Map<String, Object> property is the UDT's field map (and a list<frozen<udt>> column
        // read into a List<Map<String, Object>> a list of them), and a UDT FIELD given such a Map is written field by field, but a
        // column was not: no codec accepts the Map, it has no conversion to a UDTValue, and it was bound unchanged, so the driver
        // failed with CodecNotFoundException (a List of Maps is of a list column's own Java class and was not even offered a
        // conversion). An entity read that way could not be written back. A codec registered for the column type and the value
        // still comes first (acceptsBindValue here, and per Map element in toDriverStructValue). Same rule as the 4.x executor.
        if (!(value instanceof Map || value instanceof Collection) || !holdsCqlType(colType, false)) {
            return value;
        }

        if (colType instanceof UserType) {
            if (!(value instanceof Map) || acceptsBindValue(colType, value)) {
                return value;
            }
        } else {
            // WHY: the registry infers a collection's codec from its FIRST element, so a list of a driver UDTValue followed by a
            // field map was accepted and then failed when encoded: a value holding both is converted without asking.
            final int kinds = udtValueKinds(value, colType);

            if (kinds != (UDT_AS_MAP | UDT_AS_OTHER) && acceptsBindValue(colType, value)) {
                return value;
            }
        }

        try {
            return toDriverStructValue(value, colType, codecRegistry, true, true);
        } catch (final UdtFieldCodecNotFoundException e) {
            // WHY: the driver's exception for a value of the wrong type for its field ("[int <-> java.lang.Long]") named neither the
            // parameter nor the field. Same exception type, CQL type and Java type, with the original as the cause.
            throw e.withPrefix("Cannot bind " + valueClassName(value) + " value to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                    + colType + ": ");
        } catch (final UdtFieldValueException e) {
            // WHY: text that is not base64 for a blob field and two map keys written as the same value named neither the parameter
            // nor (below the column UDT's own fields) the field's path. Same rule as the 4.x executor.
            throw e.withPrefix("Cannot bind " + valueClassName(value) + " value to " + describeParameter(variables, namedParameters, index) + " of CQL type "
                    + colType + ": ");
        }
    }

    private static final int UDT_AS_MAP = 1;
    private static final int UDT_AS_OTHER = 2;

    // What value, a bind value of the list, set or map type cqlType, holds where the type has a UDT (at any collection depth):
    // UDT_AS_MAP for a Map, UDT_AS_OTHER for any other non-null value (a driver UDTValue, a bean of a registered codec), or both.
    private static int udtValueKinds(final Object value, final DataType cqlType) {
        if (value == null || cqlType == null) {
            return 0;
        } else if (cqlType instanceof UserType) {
            return value instanceof Map ? UDT_AS_MAP : UDT_AS_OTHER;
        } else if (!cqlType.isCollection() || !holdsCqlType(cqlType, false)) {
            return 0;
        }

        int kinds = 0;

        if (value instanceof final Collection<?> collection) {
            final DataType elementType = typeArgument(cqlType, 0);

            for (final Object element : collection) {
                if ((kinds |= udtValueKinds(element, elementType)) == (UDT_AS_MAP | UDT_AS_OTHER)) {
                    break;
                }
            }
        } else if (value instanceof final Map<?, ?> map && cqlType.getName() == DataType.Name.MAP) {
            final DataType keyType = typeArgument(cqlType, 0);
            final DataType entryValueType = typeArgument(cqlType, 1);

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                kinds |= udtValueKinds(entry.getKey(), keyType) | udtValueKinds(entry.getValue(), entryValueType);

                if (kinds == (UDT_AS_MAP | UDT_AS_OTHER)) {
                    break;
                }
            }
        }

        return kinds;
    }

    // Whether map is a field map of the UDT type colType: a Map with an entry named exactly (case-sensitively) after at least one
    // of the UDT's fields. Only such a Map is written as the UDT where a column takes one (a UDT column, or a UDT of a collection
    // column): see toStructBindValue. An empty Map, a Map of other keys (a field name in another case, a typo) and a Map that
    // cannot hold String keys are none. Same rule as the 4.x executor.
    private static boolean isUdtFieldMap(final DataType colType, final Map<?, ?> map) {
        if (colType instanceof final UserType userType && !map.isEmpty()) {
            for (final UserType.Field field : userType) {
                if (containsKeySafely(map, field.getName())) {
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
    // parameter. Same rule as the 4.x executor.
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

        // e, thrown for the value of the field fieldName of the UDT udt, as that field's exception.
        static UdtFieldCodecNotFoundException ofField(final String fieldName, final UserType udt, final CodecNotFoundException e) {
            if (e instanceof final UdtFieldCodecNotFoundException inner) {
                final String path = inner.fieldPath == null ? fieldName : fieldName + "." + inner.fieldPath;

                return new UdtFieldCodecNotFoundException(path, inner.detail, "the value of UDT field '" + path + "' of " + udtName(udt) + " " + inner.detail,
                        (CodecNotFoundException) inner.getCause());
            }

            final String detail = "has no codec (" + e.getMessage() + ")";

            return new UdtFieldCodecNotFoundException(fieldName, detail, "the value of UDT field '" + fieldName + "' of " + udtName(udt) + " " + detail, e);
        }

        // The exception for map, given as a value of the UDT udt, which names none of its fields.
        static UdtFieldCodecNotFoundException noFieldMap(final UserType udt, final Map<?, ?> map) {
            final String detail = "is a Map that names no field of " + udtName(udt)
                    + " (field names are matched exactly; a UDT of null fields is written from a Map with a field mapped to null)";
            final com.google.common.reflect.TypeToken<?> javaType = com.google.common.reflect.TypeToken.of(map.getClass());

            return new UdtFieldCodecNotFoundException(null, detail, "the value " + detail,
                    new CodecNotFoundException("Codec not found for requested operation: [" + udt + " <-> " + javaType + "]", udt, javaType));
        }

        // This exception with prefix (the bind parameter it was thrown for) before its message.
        UdtFieldCodecNotFoundException withPrefix(final String prefix) {
            return new UdtFieldCodecNotFoundException(fieldPath, detail, prefix + message, (CodecNotFoundException) getCause());
        }

        // The name of udt for a message ("ks.addr"), also of a frozen field type (whose text is "frozen<ks.addr>").
        private static String udtName(final UserType udt) {
            final String text = udt.toString();

            return udt.isFrozen() && text.startsWith("frozen<") && text.endsWith(">") ? text.substring("frozen<".length(), text.length() - 1) : text;
        }

        @Override
        public String getMessage() {
            return message;
        }
    }

    // The IllegalArgumentException for a value a UDT field rejects (text that is not base64 for a blob field) or for two map keys
    // written as the same key: thrown with the rejection's own message (which names the field and its index in its UDT), then,
    // passed up through each enclosing UDT field (setUdtFieldNamed), named by the field's path from the UDT being written ("w.b"),
    // and, once toStructBindValue has caught it, by the parameter. Same rule as the 4.x executor.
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

        // e, thrown for the value of the field fieldName of the UDT udt, as that field's exception.
        static UdtFieldValueException ofField(final String fieldName, final UserType udt, final UdtFieldValueException e) {
            final String path = e.fieldPath == null ? fieldName : fieldName + "." + e.fieldPath;

            return new UdtFieldValueException(path, e.detail,
                    "the value of UDT field '" + path + "' of " + UdtFieldCodecNotFoundException.udtName(udt) + " is rejected: " + e.detail, e.getCause());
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

    // Whether registry.codecFor(cqlType, value) certainly finds no codec, decided without that lookup: value is a Map for a UDT
    // type, a date/time value other than a Long for a time type, a non-empty collection for a list or set type that is of the
    // other kind (a Set for a list) or whose first element is such a value for the element type, or a non-empty map for a map type
    // whose first key or value is such a value for its type (the forms a UDTCodec<Map> or a Map property reads a UDT, a time and
    // their collections in), and no codec registered in registry accepts cqlType and value (nor, for a collection or map, the type
    // and value of that first element, key or value). For such a value no built-in codec matches and the registry builds
    // none (it builds one only for a driver UDTValue, TupleValue or a collection of matching elements), so its answer depends on
    // the registered codecs alone, which are asked here in its order. False when that cannot be decided (any other value, a null
    // registry, registered codecs that cannot be read, or one whose accepts check fails): the caller asks the registry, as before.
    // WHY: the driver 3 registry builds and throws a CodecNotFoundException for every miss, and since a UDTCodec<Map> decodes a
    // nested UDT as its field map and a time as a LocalTime, writing such a value back missed once per nested UDT, per time and per
    // collection element: encoding a decoded UDT with a nested UDT, a time and two lists of ten took about 258 microseconds, against
    // 6 for the same value holding driver values. No result is cached (a codec may be registered at any time, and a codec's accepts
    // may look at the value), so no lookup depends on an earlier one.
    private static boolean hasNoCodec(final CodecRegistry registry, final DataType cqlType, final Object value) {
        if (registry == null || value == null || cqlType == null) {
            return false;
        } else if (cqlType instanceof UserType) {
            if (!(value instanceof Map)) {
                return false;
            }
        } else if (cqlType.getName() == DataType.Name.TIME) {
            // The built-in time codec takes a Long; any other value is a miss unless a registered codec takes it.
            if (value instanceof Long) {
                return false;
            }
        } else if (cqlType.getName() == DataType.Name.LIST || cqlType.getName() == DataType.Name.SET) {
            if (!(value instanceof final Collection<?> collection) || collection.isEmpty()) {
                return false;
            }

            // The registry builds a list (set) codec only for a List (Set), from the codec of its first element.
            if (cqlType.getName() == DataType.Name.LIST ? value instanceof List : value instanceof Set) {
                final Object first = collection.iterator().next();

                if (first == null || !hasNoCodec(registry, typeArgument(cqlType, 0), first)) {
                    return false;
                }
            }
        } else if (cqlType.getName() == DataType.Name.MAP) {
            // The registry builds a map codec from the codecs of the first key and value; it has none if it finds none for either.
            if (!(value instanceof final Map<?, ?> map) || map.isEmpty()) {
                return false;
            }

            final Map.Entry<?, ?> first = map.entrySet().iterator().next();

            if (first.getKey() == null || first.getValue() == null
                    || !(hasNoCodec(registry, typeArgument(cqlType, 0), first.getKey()) || hasNoCodec(registry, typeArgument(cqlType, 1), first.getValue()))) {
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

    // Read access to the codecs registered in a driver 3 CodecRegistry (its codecs list, which its by-value lookup checks in order
    // after the built-in codecs), for hasNoCodec. The field is resolved once; where it cannot be (another driver version, a security
    // manager), of(...) is null and every lookup is left to the registry.
    private static final class RegisteredCodecs {
        private static final java.lang.reflect.Field CODECS = codecsField();

        private static java.lang.reflect.Field codecsField() {
            try {
                final java.lang.reflect.Field field = CodecRegistry.class.getDeclaredField("codecs");

                if (!List.class.isAssignableFrom(field.getType())) {
                    return null;
                }

                field.setAccessible(true);

                return field;
            } catch (final NoSuchFieldException | RuntimeException e) {
                logger.debug("The registered codecs of the driver's codec registry are not readable; every codec lookup asks the registry", e);
                return null;
            }
        }

        // The registered codecs of registry, or null when they cannot be read. The live list: read, never changed.
        @SuppressWarnings("unchecked")
        static List<TypeCodec<?>> of(final CodecRegistry registry) {
            if (CODECS == null || registry == null) {
                return null;
            }

            try {
                return (List<TypeCodec<?>>) CODECS.get(registry);
            } catch (final IllegalAccessException | RuntimeException e) {
                return null;
            }
        }
    }

    /**
     * Returns the local time of day of a date/time bind value for a {@code time} column, or {@code null} if {@code value} is
     * not a date/time value.
     */
    private static LocalTime toTimeOfDay(final Object value) {
        // Each java.time value gives its own local time, read from the value itself: N.convert(value, LocalTime.class) parses the
        // text of a LocalDateTime or OffsetTime and fails (it converts a ZonedDateTime, OffsetDateTime or Instant to the same
        // time as here). An Instant uses the current JVM default zone; N.convert reads Date/Time/Timestamp in
        // the default zone captured at AbstractTemporalType initialization. A Calendar uses its own zone.
        if (value instanceof final LocalTime localTime) {
            return localTime;
        } else if (value instanceof final java.time.LocalDateTime localDateTime) {
            return localDateTime.toLocalTime();
        } else if (value instanceof final java.time.OffsetDateTime offsetDateTime) {
            return offsetDateTime.toLocalTime();
        } else if (value instanceof final java.time.ZonedDateTime zonedDateTime) {
            return zonedDateTime.toLocalTime();
        } else if (value instanceof final java.time.OffsetTime offsetTime) {
            return offsetTime.toLocalTime();
        } else if (value instanceof final java.time.Instant instant) {
            return LocalTime.ofInstant(instant, java.time.ZoneId.systemDefault());
        } else if (value instanceof Date || value instanceof java.util.Calendar) {
            return N.convert(value, LocalTime.class);
        }

        return null;
    }

    /**
     * Returns the time of day that {@code value}, text ({@code String}, {@code StringBuilder} or {@code StringBuffer}) bound to a
     * {@code time} column, denotes in ISO form ({@code 01:02:03.123456789}, {@code 01:02:03}), or {@code null} for any other value
     * or text.
     */
    private static LocalTime timeOfDayOfText(final Object value) {
        // WHY: a time column read into a text target is its LocalTime's text ("01:02:03.123456789"), as the 4.x executor reads it,
        // so that text binds back as the time it denotes (the 4.x executor parses it too); before, the text of the nanosecond count
        // was read and bound back. Any other text is no time of day here: the text of a nanosecond count keeps its conversion to
        // the column's Long, and empty text still binds NULL. A UDT field or a collection element of type time takes no text, as
        // in the 4.x executor.
        if (value instanceof final CharSequence text && isBlobTextClass(value.getClass())) {
            try {
                return LocalTime.parse(text);
            } catch (final java.time.format.DateTimeParseException e) {
                return null;
            }
        }

        return null;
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
        // Map or List bound to a text column with a registered TypeCodec<Map> for varchar was converted to abacus's JSON text
        // instead, although a codec registered for the value takes precedence over that conversion (see prepareStatement). Same
        // rule as the 4.x executor.
        final TypeCodec<Object> defaultCodec = codecRegistry == null ? null : codecRegistry.codecFor(colType);

        if (defaultCodec != null && codecAccepts(defaultCodec, value)) {
            return true;
        }

        // WHY: the registry is asked for every value, a container (array, Collection, Map) included, on every bind. Failed
        // container lookups used to be remembered per value shape (its class and its first element's class) to save the
        // exception the registry builds for a miss, which made a bind depend on the binds before it: a codec whose
        // accepts(Object) looks at more than that shape (a text codec accepting a List only if every element is a String) was
        // skipped for ["a", "b"] after a miss for ["a", 1], and a codec registered after a miss was not used. A value is
        // accepted or converted the same way whatever was bound before. Same rule as the 4.x executor.
        // WHY: no exception for a list or set column either. An array or a Collection of another kind bound to one (a String[] or
        // int[] property, a Set for a list column, a List for a set column) used to be offered only to the column's codec
        // (codecFor(colType): the first codec registered for that CQL type, or the driver's own) and converted when that codec
        // rejected it, to save the failed lookup. So with two codecs registered for list<int>, the int[] codec the driver itself
        // selects for an int[] was bypassed and abacus's ArrayList was bound instead. The registry gives no way to detect a miss
        // without the lookup (its registered codecs are not exposed, and it does not cache a miss), so the common miss pays for
        // it: measured per value, about 2 to 4 microseconds for an array or a Set bound to a list column or a List to a set
        // column (the registry builds a CodecNotFoundException), against about 0.1 for a value a codec accepts. Same rule as the
        // 4.x executor.
        return acceptsScalarCodec(colType, value);
    }

    // codec.accepts(value), with a collection or map value whose first element (key or value) is null not accepted.
    // WHY: a driver 3 collection codec passes that element to its element codec's accepts(Object), which rejects a null with
    // NullPointerException, so a single Map {tags=null} for a map<text, text> column's "?" (the named-parameter container, bound
    // NULL by the 4.x executor) and a single [null, "a"] for a list<text> column failed with NullPointerException. Such a value has
    // no element to match a codec by.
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
                // A UDT's field map, a time of day or a collection of them no codec is registered for: no lookup, which builds an
                // exception for the miss.
                return false;
            }

            return codecRegistry.codecFor(colType, value) != null;
        } catch (final CodecNotFoundException e) {
            return false;
        } catch (final IllegalArgumentException | ClassCastException | NullPointerException e) {
            // WHY: for a collection or map value no registered codec accepts, the registry builds a codec from its first
            // element (key and value), which it rejects when null (NullPointerException "Parameter value cannot be null"). Such a
            // value has no codec of its own; it is converted (or reported by the driver) like any other. Same rule as the 4.x
            // executor.
            if (value instanceof Collection || value instanceof Map) {
                return false;
            }

            throw e;
        }
    }

    /**
     * Returns the cached {@code PreparedStatement} for {@code cql}, preparing (and caching) it on a miss. A closed
     * statement cache is treated as a miss: the statement is then prepared without being cached.
     *
     * @throws RuntimeException if the driver cannot prepare the CQL (for example, because the session is closed)
     */
    private PreparedStatement getOrPrepareStatement(final String cql) throws RuntimeException {
        final boolean poolable = cql.length() <= POOLABLE_LENGTH;
        PreparedStatement preStmt = null;

        if (poolable) {
            final PoolableAdapter<PreparedStatement> wrapper = getCachedStatement(cql);

            if (wrapper != null) {
                preStmt = wrapper.value();
            }
        }

        if (preStmt == null) {
            preStmt = prepare(cql);

            if (poolable) {
                cacheStatement(cql, preStmt);
            }
        }

        return preStmt;
    }

    // The pool closes itself in a JVM shutdown hook (and in close()), after which get()/put() throw IllegalStateException.
    // The cache is only an optimization, so CQL executed from an application's own shutdown hook, which may run after the
    // pool's hook, must not fail because of it; any other IllegalStateException is not a closed-cache miss and propagates.
    private PoolableAdapter<PreparedStatement> getCachedStatement(final String cql) {
        try {
            return preparedStatementPool.get(cql);
        } catch (final IllegalStateException e) {
            if (preparedStatementPool.isClosed()) {
                return null;
            }

            throw e;
        }
    }

    private void cacheStatement(final String cql, final PreparedStatement preStmt) {
        try {
            preparedStatementPool.put(cql, Poolable.wrap(preStmt));
        } catch (final IllegalStateException e) {
            if (!preparedStatementPool.isClosed()) {
                throw e;
            }
        }
    }

    /**
     * Calls {@link Session#prepare(String)} on the underlying session without changing
     * the returned prepared statement's settings.
     *
     * <p>The driver shares prepared statements for repeated queries. All executor-specific
     * settings are applied to fresh bound statements via {@link #configStatement(Statement)},
     * so they cannot affect another executor or a caller binding the shared prepared statement.</p>
     *
     * @param query the CQL query to prepare; must be non-null
     * @return a shared {@link PreparedStatement}, ready for
     *         {@link #bind(PreparedStatement, Object...)}
     * @throws IllegalArgumentException if {@code query} is null
     * @throws RuntimeException if the driver cannot prepare {@code query} (for example, invalid CQL, no reachable
     *         host, or a closed session)
     */
    @Override
    protected PreparedStatement prepare(final String query) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(query, cs.query);

        if (logger.isDebugEnabled()) {
            logger.debug("Preparing CQL: {}", query);
        }

        // Driver 3 caches this mutable object across callers. Configure only the fresh BoundStatement in bind().
        return session.prepare(query);
    }

    /**
     * Binds the supplied positional parameters to {@code preStmt} and applies this
     * executor's {@link StatementSettings} to the resulting {@link BoundStatement}.
     *
     * @param preStmt the prepared statement to bind
     * @param parameters the positional parameter values, already coerced to the column types
     * @return a {@link BoundStatement} ready for execution
     * @throws IllegalArgumentException if {@code preStmt} is null, more values are supplied than the prepared statement has variables, or
     *         the configured serial consistency is not a serial level or the configured read timeout is negative
     * @throws CodecNotFoundException if no registered codec maps a value's Java type to its column type
     * @throws InvalidTypeException if a parameter value cannot be assigned to its declared column type
     */
    @Override
    protected BoundStatement bind(final PreparedStatement preStmt, final Object... parameters)
            throws IllegalArgumentException, CodecNotFoundException, InvalidTypeException {
        N.checkArgNotNull(preStmt, cs.preStmt);

        final BoundStatement stmt = preStmt.bind(parameters);

        configStatement(stmt);

        return stmt;
    }

    /**
     * Applies this executor's {@link StatementSettings} to the given {@link Statement}.
     *
     * <p>For each setting on {@link #settings} that is non-{@code null}, the corresponding
     * property is set on {@code stmt}: consistency level, serial consistency level, retry
     * policy, read-timeout, fetch size, and tracing (enabled/disabled). If this executor
     * was built without a {@code StatementSettings}, this method is a no-op.</p>
     *
     * @param stmt the statement to configure; may be null when no setting is applied
     * @throws IllegalArgumentException if {@code stmt} is null and at least one setting is configured, the configured serial consistency
     *         is not a serial level ({@code SERIAL} or {@code LOCAL_SERIAL}), or the configured read timeout is negative
     */
    protected void configStatement(final Statement stmt) throws IllegalArgumentException {
        if (settings != null) {
            if (settings.consistency() != null || settings.serialConsistency() != null || settings.retryPolicy() != null || settings.readTimeoutMillis() != null
                    || settings.fetchSize() != null || settings.traceQuery() != null) {
                N.checkArgNotNull(stmt, cs.stmt);
            }

            if (settings.consistency() != null) {
                stmt.setConsistencyLevel(settings.consistency());
            }

            if (settings.serialConsistency() != null) {
                stmt.setSerialConsistencyLevel(settings.serialConsistency());
            }

            if (settings.retryPolicy() != null) {
                stmt.setRetryPolicy(settings.retryPolicy());
            }

            if (settings.readTimeoutMillis() != null) {
                stmt.setReadTimeoutMillis(settings.readTimeoutMillis());
            }

            if (settings.fetchSize() != null) {
                stmt.setFetchSize(settings.fetchSize());
            }

            if (settings.traceQuery() != null) {
                if (settings.traceQuery()) {
                    stmt.enableTracing();
                } else {
                    stmt.disableTracing();
                }
            }
        }
    }

    /**
     * Template-method bridge that delegates to the static
     * {@link #toList(ResultSet, Class)} with arguments reordered.
     *
     * @param <T> the target type
     * @param targetClass the per-row target type (see {@link #toList(ResultSet, Class)} for supported kinds)
     * @param rs the ResultSet to convert
     * @return a list of converted rows
     * @throws IllegalArgumentException if {@code targetClass} or {@code rs} is null, or {@code targetClass} is a single-value type but the
     *         result set does not have exactly one column
     * @throws RuntimeException if fetching rows, converting columns, or assigning bean properties fails
     */
    @Override
    protected <T> List<T> toList(final Class<T> targetClass, final ResultSet rs) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(targetClass, cs.targetClass);

        return toList(rs, targetClass);
    }

    /**
     * Template-method bridge that delegates to the static
     * {@link #extractData(ResultSet, Class)} with arguments reordered.
     *
     * @param targetClass an entity class used as a per-column type hint, or {@code null}
     * @param rs the ResultSet to extract data from
     * @return a {@link Dataset} containing all rows from the ResultSet
     * @throws IllegalArgumentException if {@code rs} is null
     * @throws RuntimeException if fetching rows or converting a column to a target property type fails
     */
    @Override
    protected Dataset extractData(final Class<?> targetClass, final ResultSet rs) throws IllegalArgumentException, RuntimeException {
        return extractData(rs, targetClass);
    }

    /**
     * Returns a lazy {@link Function} that maps {@link Row} instances to {@code T}.
     *
     * <p>The returned function defers building the actual per-column mapper until it is
     * invoked for the first row, at which point it reads the {@link ColumnDefinitions}
     * from that row and caches the resulting mapper for subsequent rows. This is the
     * template-method hook used by streaming/iterating helpers in the base executor.</p>
     *
     * @param <T> the target type
     * @param rowClass the class to map rows to (entity, {@link Map}, {@link Collection},
     *        array, or a single-value type when the result has one column); a raw-row class ({@link Row}, {@code Object} or
     *        another supertype of {@code Row}) maps each row to itself, whatever its column count
     * @return a {@link Function} that maps {@link Row} to {@code T}, lazily initialized
     */
    @Override
    protected <T> Function<Row, T> createRowMapper(final Class<T> rowClass) {
        // WHY: a raw-row class is the row itself, as toList documents and returns (resultSet.all()); earlier versions' findFirst/list/stream
        // mappers read it as a single-value type (a one-column row's value, IllegalArgumentException for a wider row). See readRow.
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
     * Adapts a user-supplied {@code (ColumnDefinitions, Row) -> T} mapper into a
     * single-argument {@link Function Function&lt;Row, T&gt;}.
     *
     * <p>Each row is passed with its own {@link ColumnDefinitions} ({@link Row#getColumnDefinitions()}), so a mapper reused
     * for rows of other result sets (or of other columns) reads each row by its own columns, as the class-based row mappers
     * do. The returned function keeps no state and may be shared.</p>
     *
     * @param <T> the target type
     * @param rowMapper the user mapper that accepts a row's column metadata and the row
     * @return a {@link Function} that maps {@link Row} to {@code T}
     */
    protected <T> Function<Row, T> createRowMapper(final BiFunction<ColumnDefinitions, Row, T> rowMapper) {
        // WHY: the definitions of the first row were cached and passed with every later row, so a row with other columns
        // (the class-based mappers read such a row by its own definitions) was described to the mapper by the wrong ones. The
        // row's own definitions are a field read, so nothing is gained by caching them. Same rule as the 4.x executor.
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
     * @return the converted first-column value; a {@code NULL} column yields the default value of {@code targetClass}:
     *         the primitive default, an empty value for Optional/Nullable/OptionalInt-like types, or {@code null} for a
     *         wrapper or other reference type
     * @throws IllegalArgumentException if {@code row} or {@code targetClass} is null
     * @throws RuntimeException if the first column cannot be read or converted to {@code targetClass}
     */
    @Override
    protected <T> T readFirstColumn(final Row row, final Class<T> targetClass) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(row, cs.row);
        N.checkArgNotNull(targetClass, cs.targetClass);

        final Object value = row.getObject(0);

        // Conversion deliberately supplies the target's default for NULL (primitive default, empty Optional-like, or null).
        return decodeValue(value, targetClass, row.getColumnDefinitions(), 0);
    }

    /**
     * Returns the single row of {@code resultSet} mapped to {@code targetClass}, or
     * {@code null} if the result set is empty.
     *
     * <p>If the result set contains exactly one row, that row is converted via
     * {@link #readRow(Row, Class)} and returned. If it contains no rows, {@code null}
     * is returned. If it contains more than one row, {@link DuplicateResultException}
     * is thrown.</p>
     *
     * @param <T> the target type
     * @param targetClass the entity class to map the row to
     * @param resultSet the ResultSet to fetch from
     * @return the single mapped row, or {@code null} if the result set is empty; for a single-value {@code targetClass},
     *         a {@code NULL} column yields the default value of {@code targetClass} (the primitive default, an empty value for
     *         Optional/Nullable/OptionalInt-like types, or {@code null} for a wrapper or other reference type)
     * @throws IllegalArgumentException if {@code resultSet} is null
     * @throws RuntimeException if fetching a row fails or its columns cannot be mapped to {@code targetClass}
     * @throws DuplicateResultException if more than one row is present
     */
    @Override
    protected <T> T fetchOnlyOne(final Class<T> targetClass, final ResultSet resultSet)
            throws IllegalArgumentException, RuntimeException, DuplicateResultException {
        N.checkArgNotNull(resultSet, cs.resultSet);

        final Row row = resultSet.one();

        if (row == null) {
            return null;
        } else if (resultSet.isExhausted()) {
            return readRow(row, targetClass);
        } else {
            throw new DuplicateResultException();
        }
    }

    // setUdtField for the field at index of udt, with a UdtFieldCodecNotFoundException or UdtFieldValueException for the field's
    // value (a Map below it naming no field of its UDT, a value a field below it rejects) reported as that field's, its path from udt
    // extended by the field (see ofField); with namePath (a value bound to a column) so is any other CodecNotFoundException, at every
    // depth below the column. Without it the driver's or a registered codec's own CodecNotFoundException propagates unchanged, as a
    // UDTCodec documents it. Same rule as the 4.x executor.
    // WHY: the driver's exception for a value of the wrong type for its field ("[int <-> java.lang.Long]") named neither the
    // parameter nor the field, and the rejection of a Map for a nested UDT not the path to it.
    // WHY: namePath reaches every nested UDT (setUdtField passes it through toDriverStructValue), not only the column UDT's own
    // fields: a value of the wrong type for inn.zip was reported as field 'inn', and text that is not base64 for a blob field named
    // neither the path nor the parameter.
    private static void setUdtFieldNamed(final UserType udt, final UDTValue udtValue, final int index, final UserType.Field field, final Object value,
            final boolean namePath) throws IllegalArgumentException, RuntimeException {
        try {
            setUdtField(udtValue, index, field.getType(), value, namePath);
        } catch (final CodecNotFoundException e) {
            if (!namePath && !(e instanceof UdtFieldCodecNotFoundException)) {
                throw e;
            }

            throw UdtFieldCodecNotFoundException.ofField(field.getName(), udt, e);
        } catch (final UdtFieldValueException e) {
            throw UdtFieldValueException.ofField(field.getName(), udt, e);
        }
    }

    /**
     * Sets one UDT field with the codec the UDT's registry selects for the field's type and the value (by value, as the driver
     * selects one for a bind value; by the value's exact class only when the registry accessor is unavailable, where an
     * {@code InetAddress} for an INET field is written natively), a {@code Collection} or {@code Map} for a {@code list},
     * {@code set} or {@code map} field by {@link #setUdtContainerField}, and with the same fallbacks as ordinary binding when no
     * registered codec accepts the value: a
     * {@code byte[]}, {@link ByteBuffer} or base64 text (a {@code String}, {@code StringBuilder} or {@code StringBuffer}) for a BLOB
     * field, the time of day of a date/time value for a
     * TIME field, and for a TIMESTAMP field any value {@code N.convert} turns into the driver's {@link Date} (a
     * {@link java.time.LocalDateTime} in the JVM default time zone; a {@link java.time.ZonedDateTime},
     * {@link java.time.OffsetDateTime} or {@link java.time.Instant} as the instant it denotes), as the same value bound to a
     * {@code timestamp} column is converted. Empty text sets the field to {@code null}, as it binds {@code NULL} to a
     * {@code timestamp} column. A value the conversion rejects (other text that is not a date, whitespace-only text included) and a
     * number that is not a whole number
     * of milliseconds within the {@code long} range (see {@link #isLossyEpochMillis(Object, long)}; a {@code timestamp} column
     * rejects the same numbers) fail with the driver's original {@link CodecNotFoundException}.
     *
     * @param namePath whether a {@code CodecNotFoundException} for the value of a field of a nested UDT is reported with the field's
     *        path (a value bound to a column, see {@link #setUdtFieldNamed})
     * @throws IllegalArgumentException if text for a BLOB field is not valid base64, or two keys of a map field are written as the
     *         same value (two field maps writing equal UDTs); below this field the message names the field by its path
     * @throws RuntimeException if no codec supports the field value, the value cannot be encoded, or the field index is invalid
     */
    @SuppressWarnings("unchecked")
    private static void setUdtField(final UDTValue udtValue, final int index, final DataType fieldType, final Object value, final boolean namePath)
            throws IllegalArgumentException, RuntimeException {
        if (value == null) {
            udtValue.setToNull(index);
        } else if ((value instanceof Collection && (fieldType.getName() == DataType.Name.LIST || fieldType.getName() == DataType.Name.SET))
                || (value instanceof Map && fieldType.getName() == DataType.Name.MAP)) {
            setUdtContainerField(udtValue, index, fieldType, value, namePath);
        } else if (value instanceof final UDTValue nestedUdt && fieldType.getName() == DataType.Name.UDT) {
            udtValue.setUDTValue(index, nestedUdt);
        } else if (value instanceof final TupleValue tuple && fieldType.getName() == DataType.Name.TUPLE) {
            udtValue.setTupleValue(index, tuple);
        } else if (UdtCodecRegistryAccess.GET_CODEC_REGISTRY != null) {
            // Class-based lookup is invariant in driver 3: it misses a Date codec that accepts a Time/Timestamp value, and a
            // UDTCodec<Map> / UDTCodec<List> / container codec registered for an interface when the runtime value is HashMap / ArrayList.
            // Resolve by value through this UDT's current registry, and keep serialization outside the lookup catch.
            // WHY: for a field of every type, not only a TIME or UDT field or a List, Set or Map value: the exact-class lookup of the
            // other fields missed the driver's own inet codec for every address (an InetAddress is always an Inet4Address or
            // Inet6Address at runtime), so a UDT inet field could not be written by a UDTCodec at all (CodecNotFoundException), nor
            // could a UDT holding an address read as a Map or bean be written back, while the same value binds to an inet column
            // and the 4.x executor writes the field. A value is now matched to a codec as the driver matches a bind value.
            final CodecRegistry registry = ClassUtil.invokeMethod(udtValue, UdtCodecRegistryAccess.GET_CODEC_REGISTRY);

            if (hasNoCodec(registry, fieldType, value)) {
                // WHY: a nested UDT's field map and a time of day other than a Long (the forms a UDTCodec<Map> now decodes a nested
                // UDT and a time in) have no codec unless one is registered for them, and the registry's lookup of such a value built
                // a CodecNotFoundException for the miss (about 10 microseconds a value, where the driver value is written in under
                // one). The fallback taken after that miss (setUdtFieldFallback), without asking the registry when it certainly has
                // no codec for the value.
                // WHY: by the field type, not the value: hasNoCodec also holds for a Map given for a time field (no codec takes it
                // either), which is no UDT value; it takes the regular path below (and fails with CodecNotFoundException there).
                if (value instanceof Map && fieldType instanceof UserType) {
                    udtValue.setUDTValue(index, (UDTValue) toDriverStructValue(value, fieldType, null, false, namePath));
                    return;
                }

                final LocalTime timeOfDay = fieldType.getName() == DataType.Name.TIME ? toTimeOfDay(value) : null;

                if (timeOfDay != null) {
                    udtValue.setTime(index, timeOfDay.toNanoOfDay());
                    return;
                }
            }

            final TypeCodec<Object> fieldCodec;

            try {
                fieldCodec = udtFieldCodec(registry, fieldType, value);
            } catch (final CodecNotFoundException e) {
                // The lookup is apart from serialization, so the codec is missing for this field's type and this value.
                if (!setUdtFieldFallback(udtValue, index, fieldType, value, e, fieldType, namePath)) {
                    throw e;
                }

                return;
            }

            udtValue.set(index, value, fieldCodec);
        } else {
            try {
                udtValue.set(index, value, (Class<Object>) value.getClass());
            } catch (final CodecNotFoundException e) {
                // The exact-class lookup cannot be separated from serialization, so the fallbacks for the field's own type apply
                // only when the exception names this value's class (a registered codec whose serializer throws
                // CodecNotFoundException for exactly that pair is treated as missing).
                final boolean missingValueCodec = e.getJavaType() != null && e.getJavaType().getRawType() == value.getClass();

                if (!setUdtFieldFallback(udtValue, index, fieldType, value, e, missingValueCodec ? e.getCqlType() : null, namePath)) {
                    throw e;
                }
            }
        }
    }

    /**
     * Sets a {@code list}, {@code set} or {@code map} UDT field from a {@code Collection} (for a {@code list} or {@code set} field)
     * or a {@code Map} (for a {@code map} field), with the codec the UDT's registry selects for the field type and the value, as the
     * driver selects one for a bind value: first for {@code value} as given (so a codec registered for it wins, a {@code Set} codec
     * for a {@code list} field included), then for its driver form, in which the UDT field maps and date/time values among its
     * elements are written as UDTs and {@code time} nanoseconds (see {@link #toDriverStructValue}) and a collection of the other
     * kind is copied into the field's kind in its iteration order. Without a codec for it (a first element that is {@code null},
     * or the registry accessor is unavailable) the driver form is written with the field's own codec.
     *
     * @throws IllegalArgumentException if two keys of a map are written as the same value (see {@link #toDriverStructValue}), or
     *         a nested field rejects its value
     * @throws RuntimeException if the value cannot be encoded or the field index is invalid
     */
    @SuppressWarnings("unchecked")
    private static void setUdtContainerField(final UDTValue udtValue, final int index, final DataType fieldType, final Object value, final boolean namePath)
            throws RuntimeException {
        // WHY: the field was always written with setList/setSet/setMap, whose codec is the FIRST one registered for the field's CQL
        // type. With another codec registered for that type (an int[] codec for list<int>, a mapped codec), every ordinary List,
        // Set or Map value failed with ClassCastException, although the same value binds to a column (the driver selects the codec
        // by value there) and the 4.x executor selects by value; and a codec registered for the value as given was bypassed.
        final CodecRegistry registry = UdtCodecRegistryAccess.GET_CODEC_REGISTRY == null ? null
                : ClassUtil.invokeMethod(udtValue, UdtCodecRegistryAccess.GET_CODEC_REGISTRY);
        TypeCodec<Object> fieldCodec = registry == null ? null : udtFieldCodecOrNull(registry, fieldType, value);

        if (fieldCodec != null) {
            udtValue.set(index, value, fieldCodec);
            return;
        }

        // WHY: a Set for a list<..> field (a bean's Set property, a LinkedHashSet in a UDTCodec<Map> value) and a List for a
        // set<..> field have no codec of their own; they are copied into the field's kind, in iteration order.
        // WHY: the UDT and time elements in the forms a UDTCodec<Map> reads them (field maps, LocalTimes) are written back as
        // driver values (toDriverStructValue).
        Object driverValue = toDriverStructValue(value, fieldType, udtCodecRegistry(udtValue, fieldType), false, namePath);

        if (fieldType.getName() == DataType.Name.LIST && !(driverValue instanceof List)) {
            driverValue = new ArrayList<>((Collection<?>) driverValue);
        } else if (fieldType.getName() == DataType.Name.SET && !(driverValue instanceof Set)) {
            driverValue = new java.util.LinkedHashSet<>((Collection<?>) driverValue);
        }

        if (registry != null && driverValue != value && (fieldCodec = udtFieldCodecOrNull(registry, fieldType, driverValue)) != null) {
            udtValue.set(index, driverValue, fieldCodec);
        } else if (fieldType.getName() == DataType.Name.LIST) {
            udtValue.setList(index, (List<Object>) driverValue);
        } else if (fieldType.getName() == DataType.Name.SET) {
            udtValue.setSet(index, (Set<Object>) driverValue);
        } else {
            udtValue.setMap(index, (Map<Object, Object>) driverValue);
        }
    }

    // udtFieldCodec(registry, fieldType, value), or null when the registry has no codec for the value.
    private static TypeCodec<Object> udtFieldCodecOrNull(final CodecRegistry registry, final DataType fieldType, final Object value) {
        try {
            if (hasNoCodec(registry, fieldType, value)) {
                // A collection of field maps or times of day no codec is registered for: no lookup, which builds an exception.
                return null;
            }

            return udtFieldCodec(registry, fieldType, value);
        } catch (final CodecNotFoundException e) {
            return null;
        }
    }

    /**
     * Sets the UDT field at {@code index} from {@code value} by the fallbacks of {@link #setUdtField}, after no codec was found
     * for the value ({@code e}): a value wrapper's content, a {@code Map} for a nested UDT field, and, when the codec is missing
     * for the field's own type and the value's class ({@code missType} is that type), the BLOB, INET, TIME and TIMESTAMP rules.
     *
     * @param missType the CQL type {@code e} reports the missing codec for when it reports it for {@code value}'s class, else
     *        {@code null}
     * @param namePath see {@link #setUdtField(UDTValue, int, DataType, Object, boolean)}
     * @return {@code false} if no fallback applies; the caller then throws {@code e} (a rejected TIMESTAMP conversion is added to it
     *         as a suppressed exception)
     * @throws IllegalArgumentException if text for a BLOB field is not valid base64
     */
    private static boolean setUdtFieldFallback(final UDTValue udtValue, final int index, final DataType fieldType, final Object value,
            final CodecNotFoundException e, final DataType missType, final boolean namePath) throws IllegalArgumentException {
        final Object unwrapped = wrappedValue(value);

        if (unwrapped != NOT_A_WRAPPER) {
            setUdtField(udtValue, index, fieldType, unwrapped, namePath);
            return true;
        } else if (value instanceof Map && fieldType instanceof UserType) {
            // WHY: a nested UDT's field map, the form a UDTCodec<Map> reads it in (mapFieldValue), is written back as
            // that UDT, field by field by name, as a UDTCodec<Map> writes one (no codec accepts the Map itself); a Map that names
            // none of its fields is rejected there (CodecNotFoundException).
            udtValue.setUDTValue(index, (UDTValue) toDriverStructValue(value, fieldType, null, false, namePath));
            return true;
        } else if (missType == null) {
            return false;
        }

        if ((value instanceof byte[] || value instanceof ByteBuffer) && DataType.blob().equals(missType)) {
            // Preserve a registered runtime-type codec; otherwise use the driver's native BLOB representation.
            udtValue.setBytes(index, value instanceof final byte[] bytes ? ByteBuffer.wrap(bytes) : (ByteBuffer) value);
        } else if (value instanceof final CharSequence chars && isBlobTextClass(value.getClass()) && DataType.blob().equals(missType)) {
            // WHY: the same rule as text bound to a blob column (toBindValue): a String, StringBuilder or StringBuffer is base64,
            // decoded into a buffer positioned at 0, and text that is not base64 is rejected with a message naming the field
            // (this failed with CodecNotFoundException, while the column path bound an empty blob).
            final byte[] bytes;

            try {
                bytes = Strings.base64Decode(chars.toString());
            } catch (final IllegalArgumentException decodeFailure) {
                throw new UdtFieldValueException("Cannot set text to UDT field " + udtFieldDescription(udtValue, index)
                        + " of CQL type blob: the text is not valid base64 (" + decodeFailure.getMessage() + ")", decodeFailure);
            }

            udtValue.setBytes(index, ByteBuffer.wrap(bytes));
        } else if (value instanceof final InetAddress inetAddress && DataType.inet().equals(missType)) {
            // Reached only with the exact-class lookup (the registry accessor is unavailable), which misses the driver's inet
            // codec for an Inet4Address or Inet6Address: write the address with the driver's native inet representation.
            udtValue.setInet(index, inetAddress);
        } else if (DataType.time().equals(missType)) {
            // The time of day of a date/time value (a registered codec accepting the value was looked up first).
            final LocalTime timeOfDay = toTimeOfDay(value);

            if (timeOfDay == null) {
                return false;
            }

            udtValue.setTime(index, timeOfDay.toNanoOfDay());
        } else if (DataType.timestamp().equals(missType)) {
            // WHY: driver 3 has no java.time codecs, so a LocalDateTime, ZonedDateTime, OffsetDateTime or Instant in a
            // TIMESTAMP field failed with CodecNotFoundException although the same value bound to a timestamp column is
            // converted to the driver's Date (TIMESTAMP maps to Date in namedDataType). Reject ByteBuffer and a number that
            // is not a whole number of milliseconds within the long range (fractional, NaN, infinite or overflowing, which
            // N.convert saturates or wraps: see isLossyEpochMillis; toBindValue rejects the same numbers for a timestamp
            // column) with the driver's original CodecNotFoundException.
            final Date timestamp;

            try {
                timestamp = convertValue(value, Date.class);
            } catch (final ClassCastException | IllegalArgumentException | ArithmeticException | ParsingException
                    | java.time.DateTimeException conversionFailure) {
                e.addSuppressed(conversionFailure);
                return false;
            }

            if (timestamp == null) {
                // WHY: empty text converts to null; it was rejected here (CodecNotFoundException) while the same text
                // bound to a timestamp column binds NULL, as such a field also did in earlier versions. Set the field to null.
                // Same rule as the 4.x executor.
                udtValue.setToNull(index);
            } else if (isLossyEpochMillis(value, timestamp.getTime())) {
                return false;
            } else {
                udtValue.setTimestamp(index, timestamp);
            }
        } else {
            return false;
        }

        return true;
    }

    // registry.codecFor(fieldType, value), with a Collection or Map value no codec accepts reported as a CodecNotFoundException.
    // WHY: the 4.x registry infers a codec for such a value from its first element and fails with ClassCastException or
    // IllegalArgumentException (Optional.of(List.of(1)) for a text field), which skipped setUdtField's CodecNotFoundException
    // fallbacks; the driver 3 registry reports a missing codec for every such value found (a List or Map for a text, time or
    // map field) as CodecNotFoundException already, so here this is a guard only, for the same exceptions and for the
    // NullPointerException it raises for a null first element (see acceptsScalarCodec). Same rule as the 4.x executor.
    private static TypeCodec<Object> udtFieldCodec(final CodecRegistry registry, final DataType fieldType, final Object value) {
        try {
            return registry.codecFor(fieldType, value);
        } catch (final IllegalArgumentException | ClassCastException | NullPointerException e) {
            if (value instanceof Collection || value instanceof Map) {
                throw new CodecNotFoundException(e, fieldType, com.google.common.reflect.TypeToken.of(value.getClass()));
            }

            throw e;
        }
    }

    // The codec registry of udtValue, for toDriverStructValue: null when fieldType holds no UDT or time (nothing to look up) or the
    // registry accessor is unavailable.
    private static CodecRegistry udtCodecRegistry(final UDTValue udtValue, final DataType fieldType) {
        return UdtCodecRegistryAccess.GET_CODEC_REGISTRY == null || !holdsCqlType(fieldType, true) ? null
                : ClassUtil.invokeMethod(udtValue, UdtCodecRegistryAccess.GET_CODEC_REGISTRY);
    }

    /**
     * Returns the driver form of {@code value}, a UDT field value (or an element, key or value of one) of CQL type {@code cqlType}:
     * the forms a {@code UDTCodec<Map>} reads a UDT in (see {@link #mapFieldValue}) written back. A {@code Map} for a UDT that names
     * at least one of its fields is that UDT, each field set from the entry named exactly after it ({@code null} without one), as a
     * {@code UDTCodec<Map>} writes one (one that names none is rejected, see the overload below);
     * a date/time value other than a {@code Long} for a {@code time} is its {@code Long} nanoseconds (see {@link #toTimeOfDay});
     * a collection or map whose CQL type holds a UDT or time is a copy with its elements, keys and values so converted, or
     * {@code value} itself when none changed: an {@code ArrayList} for a {@code list} type, keeping every element (also of a
     * {@code Set} given for it), a {@code LinkedHashSet} for a {@code set} type (elements written as equal values are one element,
     * as in any set), and a {@code LinkedHashMap} for a {@code map} type, in the value's iteration order. A value a codec of
     * {@code registry} (when non-null) accepts as it is, a {@code UDTValue}, a {@code Long} and any
     * other value are returned unchanged. Entries of the {@code Map} that name no field are ignored; a name is matched exactly
     * (case-sensitively).
     * WHY: a registered {@code UDTCodec<Map>} now reads a nested UDT as its field map and a time as a {@code LocalTime}, also
     * inside a collection field (the rules of the unregistered path); its own encoder must accept what it decodes.
     *
     * <p>For a UDT field value {@code columnValue} is false; for a value bound to a column (see {@link #toStructBindValue}) it is
     * true. A {@code Map} that no codec accepts is written as the UDT only if
     * it has an entry named after at least one of the UDT's fields (see {@link #isUdtFieldMap(DataType, Map)}); one that names
     * none (an empty one included) is rejected at every depth (a nested UDT field, the fields of that UDT, ...), except that with
     * {@code columnValue} such a {@code Map} where the column itself takes the UDT (the column's UDT, or a UDT element, key or
     * value of its collection) is returned unchanged, for the driver to reject.</p>
     *
     * @param namePath whether a {@code CodecNotFoundException} for a field value at any depth is reported with the field's path (a
     *        value bound to a column); without it the driver's or a registered codec's own exception propagates unchanged
     * @throws CodecNotFoundException if a field value has no codec (with {@code namePath} the message names the field by its path),
     *         or a {@code Map} below the column names no field of its UDT (the message names the field by its path)
     * @throws IllegalArgumentException if a field value is rejected (text that is not base64 for a {@code blob} field; the message
     *         names the field by its path), or two keys of a map are written as the same key (two field maps writing equal UDTs,
     *         two times of day of the same nanosecond), which would lose an entry
     * @throws RuntimeException if a nested field value cannot be set
     */
    private static Object toDriverStructValue(final Object value, final DataType cqlType, final CodecRegistry registry, final boolean columnValue,
            final boolean namePath) throws RuntimeException {
        if (value == null || cqlType == null) {
            return value;
        } else if (cqlType instanceof final UserType userType) {
            if (!(value instanceof final Map<?, ?> map) || acceptsAsIs(registry, cqlType, value)) {
                return value;
            }

            // WHY: a Map that names none of the UDT's fields (an empty one, a field name in another case, a typo) is no value of it:
            // written field by field it silently stored a UDT of NULL fields over the one in the row. Where a COLUMN takes the UDT it
            // is left as it is, and the driver rejects it; at any other depth (a nested UDT field, a UDT element, key or value of a
            // collection field) it is rejected here. A UDT read into a Map names every field (a null one too), so it is written back.
            // Same rule as the 4.x executor.
            if (!isUdtFieldMap(userType, map)) {
                if (columnValue) {
                    return value;
                }

                throw UdtFieldCodecNotFoundException.noFieldMap(userType, map);
            }

            final UDTValue nested = userType.newValue();
            int idx = 0;

            for (final UserType.Field field : userType) {
                // getSafely: a Map that cannot hold String keys (a TreeMap of Integer keys) has no entry for any field.
                setUdtFieldNamed(userType, nested, idx++, field, getSafely(map, field.getName()), namePath);
            }

            return nested;
        } else if (cqlType.getName() == DataType.Name.TIME) {
            if (value instanceof Long || acceptsAsIs(registry, cqlType, value)) {
                return value;
            }

            final LocalTime timeOfDay = toTimeOfDay(value);

            return timeOfDay == null ? value : (Object) timeOfDay.toNanoOfDay();
        } else if (!cqlType.isCollection() || !holdsCqlType(cqlType, true)) {
            return value;
        } else if (value instanceof final Collection<?> collection) {
            final DataType elementType = typeArgument(cqlType, 0);
            final List<Object> converted = new ArrayList<>(collection.size());
            boolean changed = false;

            for (final Object element : collection) {
                final Object driverElement = toDriverStructValue(element, elementType, registry, columnValue, namePath);
                changed |= driverElement != element;
                converted.add(driverElement);
            }

            // WHY: by the kind of the CQL type, not of the value: a Set of field maps (or of times of day) given for a LIST was
            // rebuilt as a LinkedHashSet of driver values, so two maps writing equal UDTs (differing only in entries that name no
            // field, or one mapping a field to null where the other omits it), or a LocalTime and a LocalDateTime of the same time,
            // became one element and the list silently lost the other. A list keeps every element; only a set merges equal ones (set
            // semantics). Same rule as the 4.x executor.
            return !changed ? value : cqlType.getName() == DataType.Name.SET ? new java.util.LinkedHashSet<>(converted) : converted;
        } else if (value instanceof final Map<?, ?> map) {
            final DataType keyType = typeArgument(cqlType, 0);
            final DataType entryValueType = typeArgument(cqlType, 1);
            final Map<Object, Object> converted = N.newLinkedHashMap(map.size());
            Map<Object, Object> sourceKeys = null; // the given key of each converted key that differs from it
            boolean changed = false;

            for (final Map.Entry<?, ?> entry : map.entrySet()) {
                final Object driverKey = toDriverStructValue(entry.getKey(), keyType, registry, columnValue, namePath);
                final Object driverValue = toDriverStructValue(entry.getValue(), entryValueType, registry, columnValue, namePath);
                changed |= driverKey != entry.getKey() || driverValue != entry.getValue();

                // WHY: two keys written as the same key (two field maps writing equal UDTs, two times of day of the same nanosecond)
                // kept only the last entry, silently. Same rule as the 4.x executor.
                if (converted.containsKey(driverKey)) {
                    throw duplicateMapKey(cqlType, sourceKeys == null ? driverKey : sourceKeys.getOrDefault(driverKey, driverKey), entry.getKey(), driverKey);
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
        return new UdtFieldValueException("the map keys " + first + " and " + second + " are both written as the key " + driverKey + " of " + mapType
                + ", so one of their entries would be lost", null);
    }

    // Whether a codec of registry (null: none known) accepts value as a cqlType value as it is.
    private static boolean acceptsAsIs(final CodecRegistry registry, final DataType cqlType, final Object value) {
        if (registry == null) {
            return false;
        }

        try {
            if (hasNoCodec(registry, cqlType, value)) {
                // A field map or time of day no codec is registered for (the common case): no lookup, which builds an exception.
                return false;
            }

            return registry.codecFor(cqlType, value) != null;
        } catch (final CodecNotFoundException | IllegalArgumentException | ClassCastException | NullPointerException e) {
            return false;
        }
    }

    // "'name' (index i)" for the UDT field at position index (fields are iterated by position, as the codec writes them), or
    // "at index i" when the value has no such field, for error messages.
    private static String udtFieldDescription(final UDTValue udtValue, final int index) {
        int i = 0;

        for (final UserType.Field field : udtValue.getType()) {
            if (i++ == index) {
                return "'" + field.getName() + "' (index " + index + ")";
            }
        }

        return "at index " + index;
    }

    // Driver 3 provides no public UDT registry getter. Its protected accessor is resolved (once, when this holder class is first
    // used) for the by-value codec lookup of setUdtField and setUdtContainerField (every field value but a null and a driver
    // UDTValue or TupleValue), for udtCodecRegistry (a list, set or map field holding a UDT or time, whose Map and date/time elements
    // toDriverStructValue offers to the registry before converting them) and for the formatting of a collection holding UDT values
    // (cqlLiteral, structLiteral). Cache the Method, not a registry:
    // UserType can be rebound.
    private static final class UdtCodecRegistryAccess {
        // A private Method copy is made accessible; ClassUtil's cached Method instances are shared with other callers.
        // If access is denied, setUdtField falls back to the exact-class lookup (with its BLOB, INET, TIME and TIMESTAMP
        // fallbacks), setUdtContainerField to the field's own codec and cqlLiteral/structLiteral to the default registry's codec,
        // instead of failing class initialization.
        private static final Method GET_CODEC_REGISTRY = accessibleCodecRegistryGetter();

        private static Method accessibleCodecRegistryGetter() {
            try {
                final Method method = UDTValue.class.getDeclaredMethod("getCodecRegistry");
                method.setAccessible(true);
                return method;
            } catch (final NoSuchMethodException | RuntimeException e) {
                logger.warn("UDTValue.getCodecRegistry() is not accessible; UDT field values use exact-class codec lookup", e);
                return null;
            }
        }
    }

    /**
     * Abstract base class for codecs that translate between Cassandra User Defined Type
     * (UDT) values and Java objects (Driver 3.x).
     *
     * <p>This class extends the DataStax {@link TypeCodec} so the codec can be registered
     * with the driver's {@link CodecRegistry} and used transparently in CQL statements.
     * Subclasses (or the instance returned by {@link #create(UserType, Class)}) implement
     * {@link #serialize(Object)} and {@link #deserialize(UDTValue)} to map between the
     * UDT field layout and the Java type {@code T}. Supported Java types are
     * {@link Collection}, {@link Map}, and JavaBean classes.</p>
     *
     * <p>Collection values are mapped positionally in UDT field order. A collection may omit
     * trailing fields, which remain {@code null}; a collection with more elements than UDT fields
     * is rejected.</p>
     *
     * <p>An entity property whose bean type is mapped to a UDT by such a codec must be annotated with {@code @Column}: without
     * it the property is a sub-entity, which the statements the executor generates for an entity ({@code insert},
     * {@code update}, and select-all queries) leave out without an error (see <i>Entity-to-CQL mapping</i> in
     * {@link CassandraExecutorBase}). This concerns only the entity holding the UDT; the fields of the UDT bean itself are
     * matched by name and need no annotation.</p>
     *
     * <p>String-form serialization through {@link #format(Object)} and {@link #parse(String)}
     * uses the driver's CQL UDT-literal representation, not JSON. A raw {@link UDTValue} passed to
     * {@link #serialize(Object, ProtocolVersion)} or {@link #format(Object)} is handed to the driver's own UDT codec unchanged,
     * which bypasses a subclass's {@code serialize(T)} when {@code T} is a supertype of the driver value (for example a
     * {@code UDTCodec<Object>}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Define a custom Address class
     * public class Address {
     *     private String street;
     *     private String city;
     *     private String zipCode;
     *     // getters and setters...
     * }
     *
     * // Create a codec for the Address UDT
     * UserType addressType = cluster.getMetadata()
     *     .getKeyspace("mykeyspace")
     *     .getUserType("address");
     *
     * UDTCodec<Address> addressCodec = UDTCodec.create(addressType, Address.class);
     * cluster.getConfiguration().getCodecRegistry().register(addressCodec);
     * }</pre>
     *
     * @param <T> the Java type this codec handles
     */
    public abstract static class UDTCodec<T> extends TypeCodec<T> {

        private final UserType userType;
        private final TypeCodec<UDTValue> udtValueTypeCodec;

        /**
         * Constructs a new UDT codec bound to the specified Cassandra user type and Java class.
         *
         * @param userType the Cassandra user type definition the codec encodes/decodes
         * @param javaClazz the Java class the codec maps to (a {@link Collection},
         *                  {@link Map}, or bean class)
         * @throws IllegalArgumentException if {@code userType} or {@code javaClazz} is {@code null}, or
         *         {@code javaClazz} is a primitive type, which the driver codec contract does not support
         */
        protected UDTCodec(final UserType userType, final Class<T> javaClazz) throws IllegalArgumentException {
            super(N.checkArgNotNull(userType, cs.userType), N.checkArgNotNull(javaClazz, cs.javaClazz));
            this.userType = userType;
            udtValueTypeCodec = TypeCodec.userType(userType);
        }

        /**
         * Creates a ready-to-use UDT codec for the given user type and Java class.
         *
         * <p>The returned codec encodes/decodes UDT values as follows:</p>
         * <ul>
         *   <li>{@link Collection} subclasses: encoded as the UDT fields in declaration
         *       order; decoded into a new collection of the same type</li>
         *   <li>{@link Map} subclasses: encoded by reading each UDT field by name from the map;
         *       decoded into a new map keyed by UDT field name</li>
         *   <li>JavaBean classes: encoded and decoded by reading/writing the bean property
         *       whose name matches each UDT field name, resolved as a result column's property is by
         *       {@link CassandraExecutor#toEntity(Row, Class)} (including a declared {@code @Column} name). A field without a
         *       matching property is encoded as {@code null} and ignored on decode; a field whose property is read-only (for
         *       example getter-only) is encoded from its getter but ignored on decode</li>
         * </ul>
         * <p>UDT field values are read and written by field position, so case-sensitive (quoted) field
         * names such as {@code "firstName"} are supported.</p>
         * <p>The {@link IllegalArgumentException} for unsupported types is thrown lazily at
         * encode/decode time, not by this factory.</p>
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
         * <p>A CQL {@code time} field also accepts {@link LocalTime}, time-bearing {@code java.time}
         * values, {@link Date}, and {@link java.util.Calendar}. When the driver's codec registry is accessible
         * reflectively, a registered codec accepting the value takes precedence, including a {@code Date} codec
         * accepting a {@code java.sql.Time} or {@code java.sql.Timestamp}; its serializer failures propagate unchanged.
         * The codec is selected by value, as for column binding: the driver's registry offers the value to its codecs in
         * registration order, so a {@code Date} codec registered before a {@code java.sql.Time} codec also encodes
         * {@code java.sql.Time} values. Every other field value likewise selects its codec by value through that registry: an
         * {@code InetAddress} for an {@code inet} field (the driver's codec accepts every address class), a nested UDT field (so
         * a {@code UDTCodec<Map>} registered for the nested UDT encodes a {@code HashMap}), and a {@code List}, {@code Set} or
         * {@code Map} value, also for a {@code list}, {@code set} or {@code map} field, whichever other codecs are registered for
         * the field's CQL type (a codec registered for the value as given comes first, a {@code Set} codec for a {@code list}
         * field included). A driver {@link UDTValue} or
         * {@link TupleValue} for a UDT or tuple field is written as is, and a collection of the other kind that no codec accepts
         * for a {@code list} or {@code set} field as that field's kind (a {@code Set} copied into
         * a list, a {@code List} into a set, in iteration order). A {@code Map} that no codec accepts for a nested UDT field is
         * written as that UDT, each field from the entry named after it, as a {@code UDTCodec<Map>} writes one; a
         * {@code list}, {@code set} or {@code map} field holding UDTs or times has such maps, and date/time values no codec
         * accepts, among its elements, keys and values written likewise: a {@code list} field keeps every element (also of a
         * {@code Set} given for it, whose maps or times may be written as equal values), a {@code set} field merges equal ones,
         * and two {@code map} keys written as the same value are rejected with an {@link IllegalArgumentException} (one entry would
         * be lost). When no codec accepts a {@code java.util.Optional},
         * {@code OptionalInt}/{@code Long}/{@code Double},
         * an abacus {@code Optional}, {@code OptionalXxx} or {@code Nullable}, or a {@code Holder} value, its content is
         * written instead by these same rules ({@code null} for an empty one).
         * If no codec accepts a supported temporal value, the value's local time is encoded as nanoseconds
         * since midnight. An {@link java.time.Instant} uses the current JVM default zone; a {@code Date} uses the
         * default zone captured when Abacus's {@link com.landawn.abacus.type.AbstractTemporalType} is initialized;
         * a {@code Calendar} uses its own zone. Native {@code Long} values remain nanoseconds. A {@code Map} decodes each field as
         * a {@code Map<String, Object>} bean property of the UDT holds it: a TIME field (also a time element, key or value of a
         * collection field) as its {@link LocalTime}, a nested UDT (also one in a collection field) as its own field map (a
         * {@code LinkedHashMap}), any other field as the driver decodes it; a collection decodes TIME fields to the driver's
         * {@code Long} nanosecond value and nested UDTs to the driver's {@code UDTValue}. Bean properties of each supported date/time
         * type are converted: a {@code LocalTime} receives the time itself, and the other types receive that time of day
         * on 1970-01-01 in the current JVM default zone (a {@code java.sql.Timestamp} keeps nanoseconds), so a value
         * written from such a property reads back with the same local time of day, for a {@code Date} while the JVM default
         * zone is unchanged; the date part is not stored.</p>
         *
         * <p>A CQL {@code timestamp} field accepts the driver's native {@link Date}. If no registered codec accepts another
         * value, it is converted to a {@code Date} as a value bound to a {@code timestamp} column is (for example, a
         * {@code LocalDateTime}, {@code ZonedDateTime}, {@code OffsetDateTime}, {@code Instant}, {@code Calendar}, or epoch-millisecond
         * {@code Long}), and empty text is {@code null} (as it binds {@code NULL} to a {@code timestamp} column); a value that
         * conversion rejects, and a number that is not a whole number of milliseconds within the
         * {@code long} range (a fractional, {@code NaN}, infinite or overflowing one, which a {@code timestamp} column rejects
         * too), fails with the driver's {@link CodecNotFoundException}.</p>
         *
         * <p>A DATE, TIMESTAMP, INET or BLOB field decoded into a bean property follows the class-level <i>Date, Timestamp, Inet and
         * Blob Conversion</i> rules of {@link CassandraExecutor} (for example, a DATE field read into a {@code LocalDateTime} property
         * is the start of that day, an INET field read into a {@code String} property is the address text, and a BLOB field read into
         * a {@code String} property is the base64 text of its bytes).</p>
         *
         * <p>If reflective access to the driver's codec registry is unavailable, every field uses exact-runtime-class
         * codec lookup (an {@code InetAddress} is then written with the driver's own {@code inet} codec, and a {@code list},
         * {@code set} or {@code map} field with the field's own codec). This can miss a {@code Date} codec for a
         * {@code java.sql.Time} or {@code java.sql.Timestamp}
         * value. Lookup and serialization then share one setter call: a {@link CodecNotFoundException} identifying
         * CQL {@code time} and the value's exact runtime Java type triggers the built-in temporal conversion when
         * that conversion supports the value, even if a registered codec threw the exception from its serializer.
         * Other serializer failures propagate unchanged.</p>
         *
         * <p>For BLOB fields, Driver 3 exposes codec lookup and field serialization through the same setter. A
         * {@link CodecNotFoundException} identifying the exact runtime Java type and a supported
         * {@code blob} mapping triggers the fallback even if a registered
         * codec throws that exact exception from its serializer; other serializer failures propagate unchanged.</p>
         *
         * <p>A {@code Map} (the value of a {@code Map} codec, or one given for a nested UDT field or a UDT element, key or value of
         * a collection field, at any depth) is written as its UDT only if it names at least one of that UDT's fields (exactly,
         * case-sensitively); one that names none, an empty one included, is rejected with a {@link CodecNotFoundException} whose
         * message names the field, instead of being written as a UDT of {@code null} fields. A {@code Map} this codec decodes
         * names every field, so it is encoded back.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UserType addressType = session.getCluster().getMetadata()
         *     .getKeyspace("mykeyspace")
         *     .getUserType("address");
         *
         * UDTCodec<Address> codec = UDTCodec.create(addressType, Address.class);
         * }</pre>
         *
         * @param <T> the Java type
         * @param userType the Cassandra user type
         * @param javaClazz the Java class to map to (a {@link Collection}, {@link Map}, or bean class)
         * @return a new UDT codec instance
         * @throws IllegalArgumentException if {@code userType} or {@code javaClazz} is {@code null}, or {@code javaClazz}
         *         is a primitive type, which the driver codec contract does not support
         */
        public static <T> UDTCodec<T> create(final UserType userType, final Class<T> javaClazz) throws IllegalArgumentException {
            return new UDTCodec<>(userType, javaClazz) {
                // The UDT definition and Java class are fixed for this codec, so for a bean the property bound to each field
                // (UdtBeanBinding, shared with toStructValue; indexed by field position, see udtFieldNames) is resolved once
                // instead of for every encoded or decoded value. It is published through an immutable object (a benign race
                // only repeats the identical resolution); the resolution is redone if ParserUtil hands out a different
                // (refreshed) BeanInfo.
                private volatile UdtBeanBinding beanBinding;

                private UdtBeanBinding beanBinding() {
                    UdtBeanBinding result = beanBinding;

                    if (result == null) {
                        result = new UdtBeanBinding(javaClazz, udtFieldNames(userType));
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
                protected T deserialize(final UDTValue udtValue) throws IllegalArgumentException, RuntimeException {
                    if (udtValue == null) {
                        return null;
                    }

                    final int size = userType.size();

                    if (Collection.class.isAssignableFrom(javaClazz)) {
                        final Collection<Object> coll = N.newCollection((Class<Collection<Object>>) javaClazz, size);
                        int idx = 0;

                        // Positional, with each field's name for a rejected value (see the map branch below).
                        for (final UserType.Field field : userType) {
                            addRowValue(coll, "Field", field.getName(), udtValue.getObject(idx++));
                        }

                        // An immutable collection class gets a converted copy of the filled stand-in (see toRowClass).
                        return (T) toRowClass(coll, javaClazz);
                    } else if (Map.class.isAssignableFrom(javaClazz)) {
                        final Map<String, Object> map = N.newMap((Class<Map<String, Object>>) javaClazz, size);
                        // Read fields by position (as serialize() writes them): driver 3 resolves a String field name as a CQL
                        // identifier and lower-cases it unless quoted, so a case-sensitive field such as "firstName" is not
                        // found by its internal name. Each key is the name of the field at that position (positional
                        // iteration), not taken from getFieldNames(), which is not documented to preserve field order.
                        int idx = 0;

                        // WHY: each field value as a UDT read into a Map<String, Object> property holds it (mapFieldValue, untyped
                        // values): a time field's LocalTime, a nested UDT's field map, a collection field's UDTs and times converted
                        // alike. The raw driver values (Long nanoseconds, a UDTValue) made a registered UDTCodec<Map> read the same UDT
                        // otherwise than the unregistered path and the 4.x executor. serialize (setUdtField) writes these forms back.
                        for (final UserType.Field field : userType) {
                            putRowValue(map, "Field", field.getName(), mapFieldValue(udtValue, udtValue.getObject(idx++), field.getType(), null, true));
                        }

                        // An immutable map class gets a converted copy of the filled stand-in (see toRowClass).
                        return (T) toRowClass(map, javaClazz);
                    } else if (Beans.isBeanClass(javaClazz)) {
                        // Positional, with this codec's field types (see UdtBeanBinding.read).
                        return (T) beanBinding().read(udtValue, userType);
                    } else {
                        throw new IllegalArgumentException(
                                "Invalid Java class type: " + ClassUtil.getCanonicalClassName(javaClazz) + ". Expected: Collection, Map, or Bean class");
                    }
                }

                /**
                 * @throws IllegalArgumentException if the non-null value has an unsupported Java type, a collection has more elements than UDT
                 *         fields, text for a {@code blob} field is not valid base64 (the message names the field by its path), or two
                 *         keys of a {@code map} field are written as the same value
                 * @throws CodecNotFoundException if a field value has no codec (the driver's or a registered codec's own
                 *         exception), or a {@code Map} (the value itself, or one for a nested UDT, at any depth) names no field of
                 *         its UDT (the message names the field by its path)
                 * @throws RuntimeException if reading a bean property, resolving a field codec, or encoding a field value fails
                 */
                @Override
                protected UDTValue serialize(final T value) throws IllegalArgumentException, RuntimeException {
                    if (value == null) {
                        return null;
                    }

                    final UDTValue udtValue = newUDTValue();

                    // WHY: the layout is chosen by the codec's Java class, as deserialize(UDTValue) chooses it, not by the value's
                    // runtime class. Earlier versions tested value instanceof Collection/Map, so a UDTCodec<Object> (no field layout: deserialize
                    // rejects it) serialized a List positionally and a Map by field name, output its own deserialize could not read;
                    // such a codec now rejects every non-null value with IllegalArgumentException. For a Collection, Map or bean codec the value
                    // is a T, so the dispatch is unchanged (a Map subclass bean still takes the Map branch first).
                    if (Collection.class.isAssignableFrom(javaClazz)) {
                        final Collection<Object> coll = (Collection<Object>) value;

                        if (coll.size() > userType.size()) {
                            throw new IllegalArgumentException(
                                    "Collection size cannot exceed UDT field count: expected at most " + userType.size() + " but got " + coll.size());
                        }

                        int idx = 0;
                        final Iterator<UserType.Field> fields = userType.iterator();

                        for (final Object val : coll) {
                            setUdtFieldNamed(userType, udtValue, idx++, fields.next(), val, false);
                        }
                    } else if (Map.class.isAssignableFrom(javaClazz)) {
                        final Map<String, Object> map = (Map<String, Object>) value;

                        // WHY: a Map that names none of the UDT's fields (an empty one, a field name in another case, a typo) was
                        // written as a UDT of NULL fields, silently replacing the stored one; it is rejected, as at every depth of a
                        // UDT value (see toDriverStructValue). A UDT this codec reads names every field, so it is written back. Same
                        // rule as the 4.x executor.
                        if (!isUdtFieldMap(userType, map)) {
                            throw UdtFieldCodecNotFoundException.noFieldMap(userType, map);
                        }

                        int idx = 0;

                        for (final UserType.Field field : userType) {
                            setUdtFieldNamed(userType, udtValue, idx++, field, getSafely(map, field.getName()), false);
                        }
                    } else if (Beans.isBeanClass(javaClazz)) {
                        final BeanInfo beanInfo = ParserUtil.getBeanInfo(javaClazz);
                        //noinspection UnnecessaryLocalVariable
                        final Object bean = value;
                        final PropInfo[] propInfos = fieldPropInfos(beanInfo);
                        PropInfo propInfo = null;
                        int idx = 0;

                        for (final UserType.Field field : userType) {
                            propInfo = propInfos[idx];

                            setUdtFieldNamed(userType, udtValue, idx++, field, propInfo == null ? null : propInfo.getPropValue(bean), false);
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
         * Creates a UDT codec by looking up the user type from the cluster's metadata.
         *
         * <p>Delegates to {@link #create(UserType, Class)} after resolving the UDT named
         * {@code userTypeName} in keyspace {@code keySpace} from {@code cluster}'s metadata.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(
         *     cluster, "mykeyspace", "address", Address.class
         * );
         * }</pre>
         *
         * @param <T> the Java type
         * @param cluster the Cassandra cluster whose metadata is queried
         * @param keySpace the keyspace containing the UDT
         * @param userTypeName the name of the user type within {@code keySpace}
         * @param javaClazz the Java class to map to (a {@link Collection}, {@link Map}, or bean class)
         * @return a new UDT codec instance
         * @throws IllegalArgumentException if {@code cluster}, {@code keySpace}, {@code userTypeName}, or
         *         {@code javaClazz} is {@code null}, or the keyspace is found but the named user type is not (the
         *         lookup then yields a {@code null} user type), or {@code javaClazz} is a primitive type, which the
         *         driver codec contract does not support
         * @throws NullPointerException if the keyspace cannot be found in the metadata
         * @throws RuntimeException if reading {@code cluster}'s metadata initializes the cluster and that fails (for example,
         *         a {@link NoHostAvailableException} when no host can be reached), or the cluster was closed or failed to
         *         initialize earlier (an {@link IllegalStateException})
         */
        public static <T> UDTCodec<T> create(final Cluster cluster, final String keySpace, final String userTypeName, final Class<T> javaClazz)
                throws IllegalArgumentException, NullPointerException {
            N.checkArgNotNull(cluster, cs.cluster);
            N.checkArgNotNull(keySpace, cs.keySpace);
            N.checkArgNotNull(userTypeName, cs.userTypeName);
            N.checkArgNotNull(javaClazz, cs.javaClazz);

            return create(cluster.getMetadata().getKeyspace(keySpace).getUserType(userTypeName), javaClazz);
        }

        /**
         * Serializes a Java value into the binary representation of its UDT, delegating
         * to {@link #serialize(Object)} and then to the underlying {@link UDTValue} codec.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressType, Address.class);
         *
         * Address address = new Address("123 Main St", "Springfield");
         * ByteBuffer bytes = codec.serialize(address, ProtocolVersion.V4); // returns a non-null ByteBuffer
         *
         * ByteBuffer none = codec.serialize(null, ProtocolVersion.V4);     // returns null for a null value
         * }</pre>
         *
         * <p>A raw driver {@link UDTValue} is passed to the underlying UDT codec unchanged, without being mapped as a
         * {@code T}. The driver itself never hands one to this method (a row's field is decoded to {@code T} through this codec,
         * and {@code setUDTValue} resolves a codec by the {@code UDTValue} Java type), but caller code that resolves
         * {@code CodecRegistry.codecFor(UserType)} itself, which returns this registered codec, and passes it a value read from a
         * row reaches this method with one, as the driver's {@code UDTValue.toString()} does for {@link #format(Object)}.</p>
         *
         * @param value the value to serialize: a {@code T}, a raw {@link UDTValue} of this codec's user type passed by caller code
         *        that resolved this codec by CQL type itself, or {@code null}
         * @param protocolVersion the native protocol version negotiated with the cluster
         * @return the serialized {@link ByteBuffer}, or {@code null} for a {@code null} input
         * @throws IllegalArgumentException if the non-null value cannot be mapped to this UDT, including an unsupported Java type,
         *         a collection with more elements than UDT fields, or text for a {@code blob} field that is not valid base64
         * @throws CodecNotFoundException if neither a registered codec nor a supported BLOB, TIME or TIMESTAMP conversion can map a non-null
         *         field value to its CQL type, or a field codec reports a missing codec that does not qualify for any fallback
         * @throws InvalidTypeException if the value cannot be serialized to this UDT
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion)
                throws IllegalArgumentException, CodecNotFoundException, InvalidTypeException, RuntimeException {
            // WHY: as in format(T), the registry's codecFor(UserType) returns this registered codec, so caller code that resolves
            // the codec by CQL type itself can hand it a raw UDTValue read from a row (the driver never does here: getObject decodes
            // a field to T through this codec, and setUDTValue/getFormattedContents look a codec up by the UDTValue Java type,
            // skipping this one; only UDTValue.toString() reaches format(T) that way); serialize(value) cast it to T and threw
            // ClassCastException. A driver value already has the UDT shape: the driver's own UDT codec serializes it.
            if (value instanceof final UDTValue udtValue) {
                return udtValueTypeCodec.serialize(udtValue, protocolVersion);
            }

            return udtValueTypeCodec.serialize(serialize(value), protocolVersion);
        }

        /**
         * Deserializes the binary representation of a UDT into the target Java type, delegating
         * to the underlying {@link UDTValue} codec and then to {@link #deserialize(UDTValue)}.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressType, Address.class);
         *
         * ByteBuffer bytes = codec.serialize(new Address("123 Main St", "Springfield"), ProtocolVersion.V4);
         * Address address = codec.deserialize(bytes, ProtocolVersion.V4); // returns the reconstructed Address
         *
         * Address none = codec.deserialize(null, ProtocolVersion.V4);     // returns null for a null payload
         * }</pre>
         *
         * @param bytes the binary UDT payload, or {@code null}
         * @param protocolVersion the native protocol version negotiated with the cluster
         * @return the deserialized object, or {@code null} for a {@code null} input
         * @throws InvalidTypeException if the bytes cannot be decoded as this UDT
         * @throws IllegalArgumentException if the input cannot be decoded as this UDT or the non-null UDT cannot be mapped to the configured Java type
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public T deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion)
                throws InvalidTypeException, IllegalArgumentException, RuntimeException {
            return deserialize(udtValueTypeCodec.deserialize(bytes, protocolVersion));
        }

        /**
         * Parses a CQL UDT literal into a Java object of type {@code T}.
         *
         * <p>The driver UDT codec validates and decodes the literal first. An empty string or the
         * literal {@code "NULL"} ({@link CassandraExecutorBase#NULL_STR}) is decoded as {@code null}. The
         * accepted representation is a CQL literal, not JSON.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressType, Address.class);
         *
         * Address a = codec.parse("{street:'123 Main St',city:'Springfield'}"); // returns the parsed Address
         *
         * Address empty = codec.parse("");     // returns null (empty input)
         * Address nullS = codec.parse("NULL"); // returns null (the "NULL" sentinel)
         * }</pre>
         *
         * @param value the CQL UDT literal to parse
         * @return the parsed object, or {@code null} for empty/{@code "NULL"} input
         * @throws InvalidTypeException if the string is not a valid CQL literal for this UDT
         * @throws IllegalArgumentException if the input cannot be decoded as this UDT or the non-null UDT cannot be mapped to the configured Java type
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public T parse(final String value) throws InvalidTypeException, IllegalArgumentException, RuntimeException {
            return Strings.isEmpty(value) || NULL_STR.equalsIgnoreCase(value) ? null : deserialize(udtValueTypeCodec.parse(value));
        }

        /**
         * Formats a Java object as a CQL UDT literal.
         *
         * <p>A {@code null} value is rendered as the literal {@code "NULL"}
         * ({@link CassandraExecutorBase#NULL_STR}). The returned representation is a CQL literal, not JSON.
         * A driver {@link UDTValue}, which the driver's {@code UDTValue.toString()} passes to the codec registered for
         * its user type, is formatted as is by the driver's UDT codec.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * UDTCodec<Address> codec = UDTCodec.create(addressType, Address.class);
         *
         * String literal = codec.format(new Address("123 Main St", "Springfield")); // e.g. {street:'123 Main St',city:'Springfield'}
         *
         * String nullStr = codec.format(null); // returns "NULL"
         * }</pre>
         *
         * @param value the value to format
         * @return the CQL UDT literal (or {@code "NULL"} if {@code value} is {@code null})
         * @throws IllegalArgumentException if the non-null value cannot be mapped to this UDT, including an unsupported Java type,
         *         a collection with more elements than UDT fields, or text for a {@code blob} field that is not valid base64
         * @throws CodecNotFoundException if neither a registered codec nor a supported BLOB, TIME or TIMESTAMP conversion can map a non-null
         *         field value to its CQL type, or a field codec reports a missing codec that does not qualify for any fallback
         * @throws InvalidTypeException if a mapped UDT field cannot be formatted as its declared CQL type
         * @throws RuntimeException if mapping the non-null value invokes a failing bean accessor, cannot create the target Java object, or a
         *         field codec rejects a value
         */
        @Override
        public String format(final T value) throws IllegalArgumentException, CodecNotFoundException, InvalidTypeException, RuntimeException {
            if (value == null) {
                return NULL_STR;
            }

            // The driver's UDTValue.toString() looks its codec up by CQL type only (codecFor(UserType)), which returns this
            // registered codec, and passes the raw UDTValue: mapping it as a T failed with ClassCastException. A driver
            // value already has the UDT shape, so the driver's own UDT codec formats it directly.
            if (value instanceof final UDTValue udtValue) {
                return udtValueTypeCodec.format(udtValue);
            }

            return udtValueTypeCodec.format(serialize(value));
        }

        /**
         * Returns a new, empty {@link UDTValue} for this codec's user type.
         *
         * @return a freshly allocated UDT value
         */
        protected UDTValue newUDTValue() {
            return userType.newValue();
        }

        /**
         * Converts a Java value into a {@link UDTValue} following this codec's field layout.
         *
         * @param value the value to serialize; implementations must accept {@code null}
         * @return the populated {@link UDTValue}, or {@code null} for a {@code null} input
         * @throws RuntimeException if the value cannot be mapped between the configured Java type and the UDT, a field codec rejects a value, or
         *         a bean accessor fails
         */
        protected abstract UDTValue serialize(T value) throws RuntimeException;

        /**
         * Converts a {@link UDTValue} into the Java type handled by this codec.
         *
         * @param udtValue the UDT value to read; implementations must accept {@code null}
         * @return the deserialized Java object, or {@code null} for a {@code null} input
         * @throws RuntimeException if the value cannot be mapped between the configured Java type and the UDT, a field codec rejects a value, or
         *         a bean accessor fails
         */
        protected abstract T deserialize(UDTValue udtValue) throws RuntimeException;
    }

    /**
     * Type codec (Driver 3.x) that stores arbitrary Java objects as JSON strings in
     * Cassandra {@code varchar} columns.
     *
     * <p>On encode, the value is converted to JSON via {@code N.toJson(value)}; on
     * decode, the column text is parsed back into {@code T} via {@code N.fromJson(...)}.
     * The driver-facing string methods delegate CQL quoting and escaping to the underlying
     * {@code varchar} codec. A {@code null} reference is represented by the unquoted
     * {@code NULL} literal in string form and by a {@code null} buffer in binary form.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Register a codec for storing complex objects as JSON (StringCodec itself is package-private;
     * // registerTypeCodec is the public way to create and register one)
     * executor.registerTypeCodec(UserPreferences.class);
     *
     * // Now UserPreferences objects can be stored in VARCHAR columns
     * UserPreferences prefs = new UserPreferences();
     * executor.execute("INSERT INTO users (id, preferences) VALUES (?, ?)",
     *     userId, prefs);
     * }</pre>
     *
     * @param <T> the Java type this codec handles
     */
    static class StringCodec<T> extends TypeCodec<T> {
        private static final TypeCodec<String> stringTypeCodec = TypeCodec.varchar();
        private final Class<T> javaClazz;

        /**
         * Constructs a new JSON-over-{@code varchar} codec for the specified Java class.
         *
         * @param javaClazz the Java class this codec serializes/deserializes
         * @throws IllegalArgumentException if {@code javaClazz} is null or a primitive type
         */
        protected StringCodec(final Class<T> javaClazz) throws IllegalArgumentException {
            super(DataType.varchar(), N.checkArgNotNull(javaClazz, cs.javaClazz));
            this.javaClazz = javaClazz;
        }

        /**
         * Serializes a Java value into the binary representation of a Cassandra
         * {@code varchar}, by first encoding it to JSON via {@link #serialize(Object)}.
         *
         * @param value the value to serialize, or {@code null}
         * @param protocolVersion the native protocol version negotiated with the cluster
         * @return the serialized {@link ByteBuffer}
         * @throws ParsingException if JSON serialization rejects the value, including unsupported or cyclic content
         * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader
         */
        @Override
        public ByteBuffer serialize(final T value, final ProtocolVersion protocolVersion) throws ParsingException, UncheckedIOException {
            return stringTypeCodec.serialize(serialize(value), protocolVersion);
        }

        /**
         * Deserializes a Cassandra {@code varchar} payload into the target Java type, by
         * first decoding it to a string and then parsing the JSON via {@link #deserialize(String)}.
         *
         * @param bytes the binary {@code varchar} payload, or {@code null}
         * @param protocolVersion the native protocol version negotiated with the cluster
         * @return the deserialized object, or {@code null} for a {@code null} payload
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        @Override
        public T deserialize(final ByteBuffer bytes, final ProtocolVersion protocolVersion) throws ParsingException, UncheckedIOException {
            return deserialize(stringTypeCodec.deserialize(bytes, protocolVersion));
        }

        /**
         * Parses a CQL {@code varchar} literal into a Java object of type {@code T}.
         *
         * <p>The underlying {@code varchar} codec first removes CQL quoting and unescapes the
         * JSON payload. An empty input or the unquoted {@code NULL} literal is decoded as
         * {@code null}.</p>
         *
         * @param value the CQL text literal to parse
         * @return the parsed object, or {@code null} for empty/{@code "NULL"} input
         * @throws InvalidTypeException if {@code value} is not a valid quoted CQL text literal
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        @Override
        public T parse(final String value) throws InvalidTypeException, ParsingException, UncheckedIOException {
            return Strings.isEmpty(value) || NULL_STR.equals(value) ? null : deserialize(stringTypeCodec.parse(value));
        }

        /**
         * Formats a Java object as a CQL {@code varchar} literal containing JSON.
         *
         * <p>The underlying {@code varchar} codec quotes and escapes the serialized JSON. A
         * {@code null} value is rendered as the unquoted {@code NULL} literal.</p>
         *
         * @param value the value to format
         * @return a quoted CQL text literal, or {@code NULL} if {@code value} is {@code null}
         * @throws ParsingException if JSON serialization rejects the value, including unsupported or cyclic content
         * @throws UncheckedIOException if a value serializer cannot read an underlying stream or reader
         */
        @Override
        public String format(final T value) throws ParsingException, UncheckedIOException {
            return value == null ? NULL_STR : stringTypeCodec.format(serialize(value));
        }

        /**
         * Encodes a Java object to its JSON string form. Equivalent to
         * {@code N.toJson(value)}; it does not apply CQL literal quoting.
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
         * Decodes a JSON string back into a Java object. Equivalent to
         * {@code N.fromJson(value, javaClazz)}.
         *
         * @param value the JSON string to deserialize
         * @return the deserialized object, or {@code null} for a {@code null} payload
         * @throws ParsingException if the decoded JSON syntax or structure cannot be read as {@code T}
         * @throws UncheckedIOException if a JSON value reader or converter reports an I/O failure while materializing {@code T}
         */
        protected T deserialize(final String value) throws ParsingException, UncheckedIOException {
            return value == null ? null : N.fromJson(value, javaClazz);
        }
    }

    /**
     * Configuration settings for Cassandra statements.
     *
     * <p>This class encapsulates all configurable options for statement execution,
     * including consistency levels, retry policies, timeouts, and tracing options.
     * It uses a fluent builder pattern for easy configuration.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * StatementSettings settings = StatementSettings.builder()
     *     .consistency(ConsistencyLevel.LOCAL_QUORUM)
     *     .serialConsistency(ConsistencyLevel.SERIAL)
     *     .retryPolicy(DefaultRetryPolicy.INSTANCE)
     *     .fetchSize(5000)
     *     .readTimeoutMillis(30000)
     *     .traceQuery(true)
     *     .build();
     *
     * CassandraExecutor executor = new CassandraExecutor(session, settings);
     * }</pre>
     *
     */
    @Builder
    @Data
    @Accessors(fluent = true)
    public static final class StatementSettings {
        private ConsistencyLevel consistency;
        private ConsistencyLevel serialConsistency;
        private RetryPolicy retryPolicy;
        private Integer fetchSize;
        private Integer readTimeoutMillis;
        private Boolean traceQuery;

        /**
         * Creates a new StatementSettings instance with default null values for all settings.
         *
         * <p>All statement configuration options are initialized to {@code null}, which means
         * the driver's default values will be used when statements are executed. This constructor
         * is primarily used when you want to selectively configure only specific settings using
         * the fluent setter methods.</p>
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
         * Creates a new StatementSettings instance with all specified configuration values.
         *
         * <p>This constructor allows you to set all statement execution parameters at once.
         * Any parameter set to {@code null} will use the driver's default value. This is useful
         * when you want to create a fully configured settings object in a single call without
         * using the builder pattern or fluent setters.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * StatementSettings settings = new StatementSettings(
         *     ConsistencyLevel.LOCAL_QUORUM,
         *     ConsistencyLevel.SERIAL,
         *     DefaultRetryPolicy.INSTANCE,
         *     5000,
         *     30000,
         *     false
         * );
         * CassandraExecutor executor = new CassandraExecutor(session, settings);
         * }</pre>
         *
         * @param consistency the consistency level for regular reads/writes, or {@code null} for driver default
         * @param serialConsistency the serial consistency level for conditional operations, or {@code null} for driver default
         * @param retryPolicy the retry policy for failed operations, or {@code null} for driver default
         * @param fetchSize the number of rows to fetch per page, or {@code null} for driver default
         * @param readTimeoutMillis the read timeout in milliseconds, or {@code null} for driver default
         * @param traceQuery whether to enable query tracing ({@code true}/{@code false}), or {@code null} for driver default
         */
        public StatementSettings(final ConsistencyLevel consistency, final ConsistencyLevel serialConsistency, final RetryPolicy retryPolicy,
                final Integer fetchSize, final Integer readTimeoutMillis, final Boolean traceQuery) {
            this.consistency = consistency;
            this.serialConsistency = serialConsistency;
            this.retryPolicy = retryPolicy;
            this.fetchSize = fetchSize;
            this.readTimeoutMillis = readTimeoutMillis;
            this.traceQuery = traceQuery;
        }
    }
}
