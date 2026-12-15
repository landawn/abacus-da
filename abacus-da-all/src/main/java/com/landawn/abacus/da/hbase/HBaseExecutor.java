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

package com.landawn.abacus.da.hbase;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Collection;
import java.util.Comparator;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellScanner;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Operation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.coprocessor.Batch;
import org.apache.hadoop.hbase.ipc.CoprocessorRpcChannel;
import org.apache.hadoop.hbase.util.Bytes;

import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.google.protobuf.Service;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.ExceptionUtil;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.IOUtil;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.Tuple;
import com.landawn.abacus.util.Tuple.Tuple2;
import com.landawn.abacus.util.Tuple.Tuple3;
import com.landawn.abacus.util.u;
import com.landawn.abacus.util.function.Function;
import com.landawn.abacus.util.stream.ObjIteratorEx;
import com.landawn.abacus.util.stream.Stream;

/**
 * High-level facade over Apache HBase that adds entity mapping, automatic byte-array
 * conversion, batch helpers, and a fluent {@code AnyXxx} builder API on top of the
 * native HBase client {@link Connection}/{@link Table}/{@link Admin} interfaces.
 *
 * <p>The executor owns an HBase {@link Admin} and reuses the supplied {@link Connection}.
 * Most operations acquire a short-lived {@link Table} from the connection, run the call,
 * and close the table in a {@code finally} block; the connection itself is left open
 * until {@link #close()} is invoked.</p>
 *
 * <h2>Byte-array conversion</h2>
 * <p>Convenience overloads that accept {@code Object} row keys or {@link String} column
 * families and qualifiers convert their arguments to {@code byte[]} via the package-private
 * helpers {@code toRowKeyBytes}, {@code toFamilyQualifierBytes}, and {@code toValueBytes}.
 * Overloads that take raw {@code byte[]} pass the bytes through unchanged. Strings are
 * encoded with {@link Bytes#toBytes(String)}; other objects are converted to their
 * {@code N.stringOf} form first; the remaining bytes of {@link ByteBuffer}s are copied
 * into a fresh array without changing the buffer position;
 * existing {@code byte[]} values are returned as-is. An HBase operation or {@code Any*} wrapper
 * passed as a row key is rejected with {@link IllegalArgumentException}: it is not a row-key value.</p>
 *
 * <p><b>Value wrappers of binary values (changed in this version):</b> a present {@code java.util.Optional},
 * {@code u.Optional}, {@code u.Nullable} or {@link Holder} (also nested) converts as the value it holds, so a wrapped
 * {@code byte[]} or {@code ByteBuffer} is now stored as its raw bytes, in row keys, attributes and cells alike (with the one
 * escape for cells described below). Earlier
 * versions stored a wrapped {@code byte[]} as its text ({@code "[1, -2]"}) and a wrapped {@code ByteBuffer} as no bytes.
 * Reading keeps working for such cells: a cell of a property typed as a wrapper of {@code byte[]} (plain, nested-bean,
 * versioned or generic) whose bytes are exactly that text form is decoded as the text (once: the decoded array is the value),
 * and an empty such cell reads as an empty inner wrapper, as before. So that every array still round-trips, the cell of such
 * a property is written <i>escaped</i> in the two cases the raw bytes would be read as something else: a wrapped array that
 * is empty, or whose bytes are themselves exactly such text, is written in the text form of its bytes. A wrapped empty
 * {@code byte[]} is the cell {@code "[]"} (as before), a wrapped {@code byte[]} holding the two ASCII bytes {@code "[]"} is
 * the cell {@code "[91, 93]"}, and one holding the six bytes of {@code "[1, 2]"} is the cell
 * {@code "[91, 49, 44, 32, 50, 93]"}; each reads back as exactly the array that was written, no two distinct arrays share a
 * cell, and every other array is stored as its raw bytes. A raw HBase client (or a bare {@code byte[]} property mapped to the
 * same column) sees the text form for those rare values. A versioned property of a generic nested bean (the
 * {@code T value} of a {@code Box<List<HBaseColumn<Optional<byte[]>>>>} property, or of the single-{@code HBaseColumn} or
 * {@code Map} form) was stored by earlier versions as ONE text cell holding all its versions
 * ({@code ["5:[1, 2]", "3:[3]"]}, at the put's timestamp; the {@code Map} form as a JSON object keyed by the text of its keys,
 * whatever their declared type: {@code {"a": "5:[1, 2]"}}). When the value type is a wrapper of {@code byte[]}, a cell that
 * is exactly such text still reads as those versions, and a version whose array is itself exactly such text is written
 * escaped in the same way (the cell {@code "[]"} is one version holding an empty array, not an empty collection). Both
 * spellings of a version without a value are recognized: {@code "3:null"}, which abacus-common up to 7.8.7 wrote for an
 * empty wrapper and for a {@code null} value alike and which therefore reads as a version holding an empty wrapper, and
 * the reserved marker later versions write ({@code "3:\~abacus-hbase-column:v1~R"} for an empty wrapper, {@code ...~N}
 * for a {@code null} value). This
 * does not extend to a value type that is a bare {@code byte[]} or {@code ByteBuffer} or a wrapper of {@code ByteBuffer}:
 * their cells are never escaped, so such a legacy cell cannot be told from a value and reads as one version holding the
 * cell's bytes, at the cell's timestamp (for a wrapper of {@code ByteBuffer} such a cell holds no values anyway, only
 * versions: {@code ["5:", "3:"]}). The escape follows the type the cell is read back as: an entity
 * property is escaped when its declared type is a wrapper of {@code byte[]} ({@code AnyPut.create}, the mapper), and an
 * {@code Object} value passed without a declared type ({@code AnyPut.addColumn(family, qualifier, value)} and
 * {@code AnyPut.has}) when it is a wrapper holding a {@code byte[]}. Nothing else is
 * escaped: not a bare {@code byte[]} or {@code ByteBuffer}, a wrapped {@code ByteBuffer}, an attribute or a row key, and
 * not a value that is not a whole cell: {@code AnyAppend.addColumn(family, qualifier, value)} appends the raw bytes of a
 * wrapped array (a fragment that the server concatenates onto the cell; a wrapped empty array appends no bytes), and
 * {@code has} on an {@code AnyAppend}, {@code AnyIncrement} or {@code AnyDelete} compares them raw. Such a
 * cell written by {@code AnyPut.addColumn} is therefore meant to be read by a wrapper-of-{@code byte[]} property (the
 * escape for the one-cell text of a generic nested versioned property, above, is applied only to entity properties).
 * Row keys are never escaped or decoded that way: a row-key property typed as a wrapper of {@code byte[]} (any nesting)
 * reads the row's raw bytes, so writing the entity back ({@code AnyPut.create(entity)}, the mapper's put and delete)
 * addresses the row it was read from; a row written as the text {@code "[1, -2]"} reads back as the seven bytes of that text,
 * and a row key holding the two bytes {@code "[]"} is that two-byte row. A wrapped EMPTY {@code byte[]} or
 * {@code ByteBuffer} row key has an empty byte representation and is treated exactly like a bare empty {@code byte[]} key
 * (HBase has no empty row key): every operation that builds a {@code Get}, {@code Put}, {@code Delete}, {@code Increment},
 * {@code Append} or {@code RowMutations} rejects it with {@link IllegalArgumentException}, while {@code incrementColumnValue}
 * and the coprocessor row arguments pass it to the HBase client unchanged.
 * Row-key lookups cannot be made compatible: a row keyed by a
 * wrapped {@code byte[]} under an earlier version must be looked up by its old text key (for example
 * {@code Bytes.toBytes("[1, -2]")}). A wrapper whose element type is not a binary type ({@code Optional<Object>}, a raw
 * {@code Optional}) holding a {@code byte[]} is now also written as the raw bytes (never escaped; an empty array as an empty
 * cell) and reads back as an {@code Optional<String>}
 * of them, like a bare {@code Object} property holding a {@code byte[]}. A row-key property typed as a wrapper
 * ({@code Optional<Long>}, {@code Holder<Optional<Integer>>}, ...) is now read back as its declared element type, like a bare
 * {@code Long} key, instead of as a wrapper of the row's text; so a row that does not parse as that type (row {@code "abc"} for an
 * {@code Optional<Long>} key) now fails to read with the element type's conversion exception.</p>
 *
 * <h2>Entity mapping</h2>
 *
 * <h3>Default mapping</h3>
 * <p>Without annotations, each field name is interpreted as the HBase Column Family name
 * and the column qualifier defaults to the empty string for scalar fields. Nested bean
 * fields are flattened so that each nested property becomes a qualifier under the parent
 * field's family.</p>
 *
 * <p><b>Example (no annotations):</b></p>
 * <pre>{@code
 * public static class Account {
 *     @Id
 *     private String id;            // row key (not stored as a cell)
 *     private String guid;          // HBase: "guid:"        (columnFamily=guid, qualifier="")
 *     private Name name;            // HBase: "name:firstName" and "name:lastName"
 *     private String emailAddress;  // HBase: "emailAddress:"
 *     // JavaBean getters and setters omitted
 * }
 *
 * public static class Name {
 *     private String firstName;  // HBase: "name:firstName"
 *     private String lastName;   // HBase: "name:lastName"
 *     // JavaBean getters and setters omitted
 * }
 * }</pre>
 *
 * <h3>Annotated mapping</h3>
 * <p>A class-level {@link ColumnFamily} sets the default family for every field, and a
 * field-level {@link ColumnFamily} overrides it. {@code @Column} customizes the qualifier.</p>
 *
 * <p><b>Example (annotated):</b></p>
 * <pre>{@code
 * @ColumnFamily("cf")
 * public static class Account {
 *     @Id
 *     private String id;            // row key (not stored as a cell)
 *     @Column("guid")
 *     private String guid;          // HBase: "cf:guid"
 *     @ColumnFamily("name")
 *     private Name name;            // HBase: "name:firstName" and "name:lastName"
 *     // JavaBean getters and setters omitted
 * }
 * }</pre>
 *
 * <p><b>Boolean properties:</b> a cell mapped to a {@code Boolean}/{@code boolean} property is read as text and follows
 * abacus-common's strict rule: only {@code 1} (true), {@code 0} or {@code -1} (both false), {@code y}, {@code Y}, {@code n},
 * {@code N}, {@code true} or {@code false} (any case) convert, so the {@code true}/{@code false} text this executor writes reads
 * back unchanged. Leading and trailing whitespace is ignored ({@code " TRUE "} reads as {@code true}), and an empty or
 * whitespace-only cell yields the property's default: {@code false} for {@code boolean}, {@code null} for {@code Boolean}.
 * Any other cell, such as {@code yes} or {@code 2}, or a binary {@code Bytes.toBytes(boolean)} or
 * {@code Bytes.toBytes(int)} value, throws {@link IllegalArgumentException}.</p>
 *
 * <p><b>Binary properties:</b> {@code byte[]} and {@code ByteBuffer} properties, and properties typed as a value wrapper
 * ({@code Optional}, {@code u.Optional}, {@code u.Nullable}, {@code Holder}, also nested) of one, are stored as raw bytes. For
 * wrapped {@code byte[]} this changed in this version, which still reads the text cells earlier versions wrote and, to keep
 * every value round-tripping, writes a wrapped array that is empty or is itself such text in the text form of its bytes; see
 * "Byte-array conversion" above for the rule.</p>
 *
 * <p><b>Versioned properties:</b> an {@link HBaseColumn} property reads the latest version of its cell, a
 * {@code Collection<HBaseColumn<T>>} property every version, and a {@code Map<K, HBaseColumn<T>>} property every version,
 * each under a key made from its version (the cell timestamp, in epoch milliseconds) by the declared key type {@code K}:
 * {@code Long}, {@code Object}, {@code Number} (and any other type a {@code Long} is an instance of) keep the {@code Long};
 * {@code String} (or {@code CharSequence}) gets its decimal text; {@code Integer}, {@code Short}, {@code Byte}, {@code Double}
 * and {@code Float} get the same number, and a version that the type cannot hold exactly fails the read with
 * {@link IllegalArgumentException} (two versions never share a key); {@code BigInteger} and {@code BigDecimal} get the same
 * number; {@code java.util.Date}, {@code java.sql.Date}, {@code java.sql.Time}, {@code java.sql.Timestamp}, {@code Instant},
 * {@code Calendar}/{@code GregorianCalendar}, {@code ZonedDateTime}, {@code OffsetDateTime} and {@code LocalDateTime} get the
 * instant of those milliseconds (in UTC where the type has a zone or none). Any other key type fails the read of such a cell
 * with {@link IllegalArgumentException} naming the property and its key type. A {@code TreeMap}, {@code SortedMap},
 * {@code NavigableMap} or {@code ConcurrentSkipListMap} property keeps its entries in version order, also with
 * {@code String} keys (ordered by the number they spell). When written ({@code AnyPut.create}, the mapper's {@code put}), the
 * keys are ignored: each value is written at its own {@code version()}. The writer applies the same rule, so it never writes a
 * row it cannot read back: before anything is sent it rejects, with the same {@link IllegalArgumentException}, a value to be
 * written whose version the key type cannot hold, every value of an unsupported key type, and a value left to the server
 * ({@code HBaseColumn.valueOf(value)} without a version, stored at the current time) under an {@code Integer},
 * {@code Short}, {@code Byte} or {@code Float} key, which cannot hold a current timestamp.
 * <b>Migration:</b> earlier versions read every such map with {@code Long} keys whatever key type it declared (and wrote any),
 * so a row they stored for a property with another key type may now fail to read (a timestamp version under an
 * {@code Integer} key, or a {@code Boolean}, enum, {@code LocalDate}, {@code UUID}, ... key type); declare such a property with
 * {@code Long} (or {@code Object}/{@code Number}) keys to read it.</p>
 *
 * <h2>Asynchronous access</h2>
 * <p>{@link #async()} exposes an {@link AsyncHBaseExecutor} that wraps the same operations
 * in {@link com.landawn.abacus.util.ContinuableFuture} return values, submitting them to
 * the {@link AsyncExecutor} supplied at construction (or the shared
 * {@link #DEFAULT_ASYNC_EXECUTOR}).</p>
 *
 * <h2>Scan streams</h2>
 * <p>{@code scan(...)} returns a lazy {@link Stream} that opens the underlying
 * {@link Table} and {@link ResultScanner} only when iteration begins; both are closed
 * when the stream is closed. Always consume scan streams inside a try-with-resources
 * block to avoid leaking the table or scanner.</p>
 *
 * <h2>Basic usage</h2>
 * <pre>{@code
 * HBaseExecutor executor = new HBaseExecutor(connection);
 * try {
 *     boolean exists = executor.exists("users", AnyGet.of("user123"));
 *     Result result  = executor.get("users", AnyGet.of("user123"));
 *     executor.put("users", AnyPut.of("user123").addColumn("info", "name", "John"));
 *
 *     // User is a JavaBean annotated with @Table("users") and one @Id property.
 *     HBaseMapper<User, String> mapper = executor.mapper(User.class);
 *     User user = mapper.get("user123");
 *     if (user != null) {
 *         mapper.put(user);
 *     }
 * } finally {
 *     executor.close();
 * }
 * }</pre>
 *
 * <p><b>Naming convention:</b> this executor deliberately mirrors the HBase client's own method
 * vocabulary ({@code get}, {@code scan}, {@code put}, {@code delete}, {@code append}, {@code increment},
 * {@code mutateRow}, {@code exists}) so it reads naturally to HBase users. It does <i>not</i> adopt the
 * abacus "house" CRUD vocabulary ({@code findFirst}/{@code list}/{@code insert}/{@code update}) used by
 * the {@code Condition}-based executors such as Cassandra and BigQuery.</p>
 *
 * @see com.landawn.abacus.util.HBaseColumn
 * @see com.landawn.abacus.da.hbase.annotation.ColumnFamily
 * @see AsyncHBaseExecutor
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API</a>
 */
public final class HBaseExecutor {

    static {
        final BiFunction<Result, Class<?>, Object> converter = HBaseExecutor::toValue;

        N.registerConverter(Result.class, converter);
    }

    private static final Logger logger = LoggerFactory.getLogger(HBaseExecutor.class);

    /** The empty-string column qualifier used for properties stored directly under a column family without a qualifier. */
    static final String EMPTY_QUALIFIER = Strings.EMPTY;

    /**
     * The shared {@link AsyncExecutor} that backs {@link #async()} when no executor is supplied
     * at construction. Its core pool is {@code max(64, IOUtil.CPU_CORES * 8)} threads, created as tasks arrive and kept
     * when idle. The maximum pool size {@code max(128, IOUtil.CPU_CORES * 16)} and the 180-second keep-alive are passed as
     * well, but {@link AsyncExecutor} queues tasks in an unbounded queue, so at most the core number of tasks run at once
     * and further ones wait in that queue. It is never shut down by {@link #close()}.
     */
    static final AsyncExecutor DEFAULT_ASYNC_EXECUTOR = new AsyncExecutor(//
            N.max(64, IOUtil.CPU_CORES * 8), // coreThreadPoolSize
            N.max(128, IOUtil.CPU_CORES * 16), // maxThreadPoolSize
            180L, TimeUnit.SECONDS);

    private static final Map<Class<?>, Method> classRowKeySetMethodPool = new ConcurrentHashMap<>();

    private static final Map<Class<?>, Map<NamingPolicy, Map<String, Tuple3<String, String, Boolean>>>> classFamilyColumnNamePool = new ConcurrentHashMap<>();
    // (family -> qualifier -> property, flattened-nested-bean qualifier -> property, family -> qualifier -> sole writing property
    // or CONTESTED_CELL_TP); see getFamilyColumnFieldNameMap.
    private static final Map<Class<?>, Tuple3<Map<String, Map<String, Tuple2<String, Boolean>>>, Map<String, String>, Map<String, Map<String, Tuple2<String, Boolean>>>>> classFamilyColumnFieldNamePool = new ConcurrentHashMap<>();
    // Marks (by identity) a cell in _3 that several properties write, or whose one writer would not read it back.
    private static final Tuple2<String, Boolean> CONTESTED_CELL_TP = Tuple.of("", Boolean.FALSE);

    // The pieces of the one text cell earlier versions wrote for a whole versioned property (see parseLegacyVersionedText).
    // The reserved text abacus-common (HBaseColumnType, since 7.8.8) renders after "version:" for a version without a value:
    // this prefix followed by 'R' (the value has no text: an empty value wrapper) or 'N' (the value is null).
    private static final String VERSION_MARKER_PREFIX = "\\~abacus-hbase-column:v1~";
    // The same inside a JSON string (the text of a collection or map), where the backslash is escaped.
    private static final String VERSION_MARKER_PREFIX_IN_JSON = "\\" + VERSION_MARKER_PREFIX;
    private static final byte[] VERSION_MARKER_PREFIX_BYTES = Bytes.toBytes(VERSION_MARKER_PREFIX);
    private static final byte[] VERSION_MARKER_PREFIX_IN_JSON_BYTES = Bytes.toBytes(VERSION_MARKER_PREFIX_IN_JSON);
    private static final byte[] NULL_TEXT_BYTES = Bytes.toBytes("null");
    // ":null" ends an item ("3:null") that abacus-common up to 7.8.7 wrote for a version without a value; in a collection or
    // map the item is a JSON string, so in validated text ':null"' ends either such an item or a map KEY that ends in ":null"
    // (a null ELEMENT is not preceded by ':', a map entry's null value is preceded by ": "); see normalizeLegacyNullVersions.
    private static final String LEGACY_NULL_VERSION = ":null";
    private static final String EMPTY_VERSION = ":" + VERSION_MARKER_PREFIX + "R";
    private static final String LEGACY_NULL_VERSION_IN_JSON = LEGACY_NULL_VERSION + "\"";
    private static final String EMPTY_VERSION_IN_JSON = ":" + VERSION_MARKER_PREFIX_IN_JSON + "R\"";

    private final Admin admin;

    private final Connection conn;

    private final AsyncHBaseExecutor asyncHBaseExecutor;

    /**
     * Constructs an {@code HBaseExecutor} bound to the given HBase {@link Connection},
     * using the shared {@link #DEFAULT_ASYNC_EXECUTOR} for async operations.
     *
     * <p>The default async executor is statically configured with:</p>
     * <ul>
     *   <li>Core thread pool size: {@code max(64, IOUtil.CPU_CORES * 8)}, which is also the most tasks that run at once:
     *       further tasks wait in an unbounded queue</li>
     *   <li>Max thread pool size: {@code max(128, IOUtil.CPU_CORES * 16)} (never reached, because of that queue)</li>
     *   <li>Keep-alive time: 180 seconds (core threads are kept when idle)</li>
     * </ul>
     *
     * <p>The supplied {@code conn} is not copied; closing this executor closes the
     * connection it wraps (see {@link #close()}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Configuration config = HBaseConfiguration.create();
     * Connection conn = ConnectionFactory.createConnection(config);
     *
     * HBaseExecutor executor = new HBaseExecutor(conn);  // throws UncheckedIOException if conn.getAdmin() fails
     * try {
     *     // ... perform HBase operations; closing executor closes conn too
     * } finally {
     *     executor.close();
     * }
     * }</pre>
     *
     * @param conn the HBase connection to use for database operations
     * @throws IllegalArgumentException if {@code conn} is {@code null}
     * @throws UncheckedIOException if obtaining the {@link Admin} interface from the
     *         connection fails with an {@link IOException}
     */
    public HBaseExecutor(final Connection conn) throws IllegalArgumentException, UncheckedIOException {
        this(conn, DEFAULT_ASYNC_EXECUTOR);
    }

    /**
     * Constructs an {@code HBaseExecutor} bound to the given HBase {@link Connection}
     * and a caller-supplied {@link AsyncExecutor} for asynchronous operations.
     *
     * <p>Use this constructor when you want to share or constrain the thread pool that
     * drives the {@link AsyncHBaseExecutor} returned from {@link #async()}.</p>
     *
     * <p>An {@link IOException} from {@link Connection#getAdmin()} is rethrown wrapped in
     * {@link UncheckedIOException}; if a later construction step fails, the already-obtained
     * {@link Admin} is closed quietly.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AsyncExecutor sharedPool = new AsyncExecutor(16, 32, 60L, TimeUnit.SECONDS);
     * Connection conn = ConnectionFactory.createConnection(HBaseConfiguration.create());
     *
     * HBaseExecutor executor = new HBaseExecutor(conn, sharedPool);  // throws UncheckedIOException if conn.getAdmin() fails
     * try {
     *     ContinuableFuture<Result> future = executor.async().get("users", AnyGet.of("user123"));
     * } finally {
     *     executor.close();
     * }
     * // sharedPool is NOT shut down by closing the executor — the caller owns it
     * }</pre>
     *
     * @param conn the HBase connection to use for database operations; not copied — closing
     *        this executor closes the connection
     * @param asyncExecutor the executor that drives the {@link AsyncHBaseExecutor}
     * @throws IllegalArgumentException if {@code conn} or {@code asyncExecutor} is {@code null}
     * @throws UncheckedIOException if obtaining the {@link Admin} interface from the
     *         connection fails with an {@link IOException}
     */
    public HBaseExecutor(final Connection conn, final AsyncExecutor asyncExecutor) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(conn, cs.conn);
        N.checkArgNotNull(asyncExecutor, cs.asyncExecutor);

        Admin tmpAdmin = null;
        boolean noException = false;
        try {
            tmpAdmin = conn.getAdmin();
            this.admin = tmpAdmin;
            this.conn = conn;
            this.asyncHBaseExecutor = new AsyncHBaseExecutor(this, asyncExecutor);
            noException = true;
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            if (!noException && tmpAdmin != null) {
                IOUtil.closeQuietly(tmpAdmin);
            }
        }
    }

    /**
     * Returns the HBase {@link Admin} owned by this executor.
     *
     * <p>The admin interface exposes table-management and cluster-administration calls
     * (create/drop tables, manage regions, etc.). The returned instance is owned by this
     * executor and is closed by {@link #close()}; do not close it independently.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Admin admin = executor.admin();
     * boolean tableExists = admin.tableExists(TableName.valueOf("users"));  // throws IOException
     * }</pre>
     *
     * @return the HBase admin interface bound to this executor
     * @see Admin
     */
    public Admin admin() {
        return admin;
    }

    /**
     * Returns the {@link Connection} this executor wraps.
     *
     * <p>The connection is shared by every operation performed through this executor
     * and is closed by {@link #close()}. Exposed for advanced scenarios that need to
     * issue calls directly against the native HBase API.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Connection conn = executor.connection();
     * try (Table table = conn.getTable(TableName.valueOf("users"))) {  // throws IOException
     *     Result result = table.get(new Get(Bytes.toBytes("user123")));
     * }
     * }</pre>
     *
     * @return the wrapped HBase {@link Connection}
     * @see Connection
     */
    public Connection connection() {
        return conn;
    }

    /**
     * Returns the asynchronous facade for non-blocking HBase operations.
     *
     * <p>The returned {@link AsyncHBaseExecutor} exposes the same operations as this
     * executor but submits them to the {@link AsyncExecutor} supplied at construction
     * (or {@link #DEFAULT_ASYNC_EXECUTOR}) and returns
     * {@link com.landawn.abacus.util.ContinuableFuture} results.</p>
     *
     * <p>The returned instance is owned by this executor and its lifetime is bound to
     * this {@code HBaseExecutor}; do not close it independently.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ContinuableFuture<Boolean> existsFuture = executor.async().exists("users", AnyGet.of("user123"));
     * ContinuableFuture<User>    userFuture   = executor.async().get("users", AnyGet.of("user123"), User.class);
     * }</pre>
     *
     * @return the asynchronous HBase executor bound to this executor
     * @see AsyncHBaseExecutor
     */
    public AsyncHBaseExecutor async() {
        return asyncHBaseExecutor;
    }

    /**
     * Manually registers a property of {@code cls} as the HBase row-key for the entity class.
     *
     * <p>The setter of the registered property is recorded and used by the result-to-entity
     * conversion path to populate the row-key value when reading rows. Calling this method
     * also defensively clears any previously cached column-family/qualifier name maps for
     * {@code cls}; they are lazily rebuilt on next use.</p>
     *
     * <p><strong>Deprecated:</strong> prefer annotating the row-key field with {@code @Id}
     * from one of the following:</p>
     * <ul>
     *   <li>{@code com.landawn.abacus.annotation.Id}</li>
     *   <li>{@code javax.persistence.Id}</li>
     *   <li>{@code jakarta.persistence.Id}</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Register "id" as the row key for the Account entity
     * HBaseExecutor.registerRowKeyProperty(Account.class, "id");   // void; no return value
     *
     * // Unknown property -> IllegalArgumentException
     * HBaseExecutor.registerRowKeyProperty(Account.class, "noSuchProp");   // throws IllegalArgumentException
     *
     * // A property declared as HBaseColumn (or as a Collection/Map of HBaseColumn) cannot be the row key.
     * // For an entity that declares one, e.g. "private HBaseColumn<String> hc1;":
     * HBaseExecutor.registerRowKeyProperty(AccountWithVersionedColumn.class, "hc1");   // throws IllegalArgumentException
     * }</pre>
     *
     * @param cls the entity class (must be a JavaBean class) on which to register the row-key property; must not be {@code null}
     * @param rowKeyPropertyName the name of the property to use as the row key; must not be {@code null}
     * @throws IllegalArgumentException if {@code cls} or {@code rowKeyPropertyName} is {@code null}, if {@code cls} has no getter or setter for
     *         {@code rowKeyPropertyName}, or if the property's declared type is {@link HBaseColumn} (directly, as the single type-arg of a generic
     *         such as {@code Collection<HBaseColumn>}, or as the value type of a two-arg generic such as {@code Map<?, HBaseColumn>})
     * @see com.landawn.abacus.annotation.Id
     * @deprecated Annotate the row-key field with {@code @Id} instead.
     */
    @Deprecated
    public static void registerRowKeyProperty(final Class<?> cls, final String rowKeyPropertyName) throws IllegalArgumentException {
        N.checkArgNotNull(cls, cs.cls);
        N.checkArgNotNull(rowKeyPropertyName, cs.rowKeyPropertyName);

        if (Beans.getPropGetter(cls, rowKeyPropertyName) == null || Beans.getPropSetter(cls, rowKeyPropertyName) == null) {
            throw new IllegalArgumentException("The specified class: " + ClassUtil.getCanonicalClassName(cls)
                    + " doesn't have getter or setter method for the specified row key property: " + rowKeyPropertyName);
        }

        final BeanInfo entityInfo = ParserUtil.getBeanInfo(cls);
        final PropInfo rowKeyPropInfo = entityInfo.getPropInfo(rowKeyPropertyName);
        final Method setMethod = rowKeyPropInfo.setMethod;

        if (HBaseColumn.class.equals(rowKeyPropInfo.clazz)
                || (rowKeyPropInfo.type.parameterTypes().size() == 1 && rowKeyPropInfo.type.parameterTypes().get(0).javaType().equals(HBaseColumn.class))
                || (rowKeyPropInfo.type.parameterTypes().size() == 2 && rowKeyPropInfo.type.parameterTypes().get(1).javaType().equals(HBaseColumn.class))) {
            throw new IllegalArgumentException(
                    "Unsupported row key property type: " + setMethod.toGenericString() + ". Row key property type cannot be HBaseColumn");
        }

        classRowKeySetMethodPool.put(cls, setMethod);

        classFamilyColumnNamePool.remove(cls);
        classFamilyColumnFieldNamePool.remove(cls);
    }

    /**
     * Resolves and caches the row-key property setter for {@code targetType}: either a property
     * explicitly registered via {@link #registerRowKeyProperty(Class, String)} or the single ID
     * property discovered on the class ({@code @Id}/{@code @ReadOnlyId}-annotated or, when no property
     * is annotated, a conventionally typed property named {@code id}; see {@link QueryUtil#idPropNames(Class)}).
     *
     * @param targetType the entity class whose row-key setter is requested
     * @return the setter {@link Method} of the row-key property, or {@code null} if
     *         {@code targetType} has no row-key property
     * @throws IllegalArgumentException if {@code targetType} is {@code null}, declares multiple row-key properties, a row-key property without
     *         both a getter and setter, or a row-key type containing {@code HBaseColumn}
     */
    @SuppressWarnings("deprecation")
    static Method getRowKeySetMethod(final Class<?> targetType) throws IllegalArgumentException {
        N.checkArgNotNull(targetType, cs.targetType);

        Method rowKeySetMethod = classRowKeySetMethodPool.get(targetType);

        if (rowKeySetMethod == null) {
            final List<String> ids = QueryUtil.idPropNames(targetType);

            if (ids.size() > 1) {
                throw new IllegalArgumentException("Multiple ids: " + ids + " defined/annotated in class: " + ClassUtil.getCanonicalClassName(targetType));
            } else if (ids.size() == 1) {
                registerRowKeyProperty(targetType, ids.get(0));
                rowKeySetMethod = classRowKeySetMethodPool.get(targetType);
            }

            if (rowKeySetMethod == null) {
                rowKeySetMethod = ClassUtil.SENTINEL_METHOD;
                classRowKeySetMethodPool.put(targetType, rowKeySetMethod);
            }
        }

        return rowKeySetMethod == ClassUtil.SENTINEL_METHOD ? null : rowKeySetMethod;
    }

    /**
     * Returns the cached property-to-column mapping for {@code entityClass} under
     * {@code namingPolicy}, building it from the class's {@code @ColumnFamily}/{@code @Column}
     * annotations (and the given naming policy) on first use.
     *
     * @param entityClass the entity class to map
     * @param namingPolicy the naming policy applied to property names without annotations
     * @return a map from property name to a {@link Tuple3} of (column family name, column
     *         qualifier name, whether an explicit {@code @Column} annotation is present)
     * @throws IllegalArgumentException if {@code entityClass} or {@code namingPolicy} is {@code null}
     */
    static Map<String, Tuple3<String, String, Boolean>> getClassFamilyColumnNameMap(final Class<?> entityClass, final NamingPolicy namingPolicy)
            throws IllegalArgumentException {
        N.checkArgNotNull(entityClass, cs.entityClass);
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);

        final Map<NamingPolicy, Map<String, Tuple3<String, String, Boolean>>> namingPolicyFamilyColumnNameMap = classFamilyColumnNamePool
                .computeIfAbsent(entityClass, k -> new ConcurrentHashMap<>());

        return namingPolicyFamilyColumnNameMap.computeIfAbsent(namingPolicy, k -> {
            final Map<String, Tuple3<String, String, Boolean>> classFamilyColumnNameMap = new HashMap<>();

            final BeanInfo entityInfo = ParserUtil.getBeanInfo(entityClass);
            final ColumnFamily defaultColumnFamilyAnno = entityInfo.getAnnotation(ColumnFamily.class);
            final String defaultColumnFamilyName = hasColumnFamilyValue(defaultColumnFamilyAnno) ? getAnnotatedColumnFamily(defaultColumnFamilyAnno) : null;

            for (final PropInfo propInfo : entityInfo.propInfoList) {
                String columnFamilyName = null;
                String columnName = null;
                boolean hasColumnAnnotation = false;

                final ColumnFamily propColumnFamilyAnno = propInfo.getAnnotation(ColumnFamily.class);

                if (hasColumnFamilyValue(propColumnFamilyAnno)) {
                    columnFamilyName = getAnnotatedColumnFamily(propColumnFamilyAnno);
                } else if (Strings.isNotEmpty(defaultColumnFamilyName)) {
                    columnFamilyName = defaultColumnFamilyName;
                } else {
                    columnFamilyName = formatName(propInfo.name, namingPolicy);
                }

                if (propInfo.columnName.isPresent()) {
                    columnName = propInfo.columnName.get();
                    hasColumnAnnotation = true;
                } else {
                    columnName = formatName(propInfo.name, namingPolicy);
                }

                classFamilyColumnNameMap.put(propInfo.name, Tuple.of(columnFamilyName, columnName, hasColumnAnnotation));
            }

            return classFamilyColumnNameMap;
        });
    }

    // _1: family -> qualifier -> (property, has @Column); _2: qualifier -> property, for this class flattened as a nested bean;
    // _3: family -> qualifier -> the only property that writes that cell (see the end of the method). toValue consults _3 only
    // for a non-empty qualifier without an entry in _1, and never counts a _3 entry as a member of the family when it searches
    // the family's nested beans, so a _3 entry cannot change how any other cell is routed.
    @SuppressWarnings("deprecation")
    private static Tuple3<Map<String, Map<String, Tuple2<String, Boolean>>>, Map<String, String>, Map<String, Map<String, Tuple2<String, Boolean>>>> getFamilyColumnFieldNameMap(
            final Class<?> entityClass) {
        Tuple3<Map<String, Map<String, Tuple2<String, Boolean>>>, Map<String, String>, Map<String, Map<String, Tuple2<String, Boolean>>>> familyColumnFieldNameMapTP = classFamilyColumnFieldNamePool
                .get(entityClass);

        if (familyColumnFieldNameMapTP == null) {
            final BeanInfo entityInfo = ParserUtil.getBeanInfo(entityClass);
            final ColumnFamily defaultColumnFamily = entityInfo.getAnnotation(ColumnFamily.class);
            final String defaultColumnFamilyName = hasColumnFamilyValue(defaultColumnFamily) ? getAnnotatedColumnFamily(defaultColumnFamily) : null;

            familyColumnFieldNameMapTP = Tuple.of(new HashMap<>(), new HashMap<>(entityInfo.propInfoList.size()), new HashMap<>());

            final Tuple3<Map<String, Map<String, Tuple2<String, Boolean>>>, Map<String, String>, Map<String, Map<String, Tuple2<String, Boolean>>>> finalFamilyColumnFieldNameMapTP = familyColumnFieldNameMapTP;
            final List<Tuple2<String, Tuple2<String, Boolean>>> familyVariantClaims = new ArrayList<>();
            final Map<String, Tuple2<String, Boolean>> propColumnFieldTPs = new HashMap<>(entityInfo.propInfoList.size());

            for (final PropInfo propInfo : entityInfo.propInfoList) {
                List<String> columnFamilyNames = null;
                List<String> claimedFamilyNameVariants = N.emptyList();
                List<String> columnNames = null;
                boolean hasColumnAnnotation = false;

                final ColumnFamily propColumnFamilyAnno = propInfo.getAnnotation(ColumnFamily.class);
                final boolean hasFixedColumnFamily = hasColumnFamilyValue(propColumnFamilyAnno) || Strings.isNotEmpty(defaultColumnFamilyName);

                if (hasColumnFamilyValue(propColumnFamilyAnno)) {
                    columnFamilyNames = N.asList(getAnnotatedColumnFamily(propColumnFamilyAnno));
                } else if (Strings.isNotEmpty(defaultColumnFamilyName)) {
                    columnFamilyNames = N.asList(defaultColumnFamilyName);
                } else {
                    // A naming-policy variant must not hijack a name an earlier property already registered, but the
                    // property's own (CAMEL_CASE) name is always kept: dropping it would silently lose this property's
                    // cells whenever an earlier property claimed the same name (e.g. an explicit @ColumnFamily/@Column).
                    final List<String> familyNameVariants = Stream.of(NamingPolicy.values()).map(it -> formatName(propInfo.name, it)).toList();
                    final List<String> unclaimedFamilyNames = Stream.of(familyNameVariants)
                            .filter(it -> it.equals(propInfo.name) || !finalFamilyColumnFieldNameMapTP._1.containsKey(it))
                            .toList();

                    columnFamilyNames = unclaimedFamilyNames;
                    claimedFamilyNameVariants = Stream.of(familyNameVariants).filter(it -> !unclaimedFamilyNames.contains(it)).toList();
                }

                if (propInfo.columnName.isPresent()) {
                    columnNames = N.asList(propInfo.columnName.get());
                    hasColumnAnnotation = true;
                } else {
                    // A qualifier variant is a real write coordinate only in a fixed (annotated or class-default) family: there
                    // AnyPut writes formatName(name, policy) as the qualifier; elsewhere it writes the empty qualifier. So in a
                    // fixed family the variant is checked against that family below, not dropped because another family uses
                    // the same name: dropping it made a SNAKE_CASE mapper lose a cell it wrote itself.
                    columnNames = Stream.of(NamingPolicy.values())
                            .map(it -> formatName(propInfo.name, it))
                            .filter(it -> hasFixedColumnFamily || it.equals(propInfo.name) || !finalFamilyColumnFieldNameMapTP._2.containsKey(it))
                            .transform(s -> propInfo.type.isBean() || (Strings.isEmpty(defaultColumnFamilyName) && !hasColumnFamilyValue(propColumnFamilyAnno))
                                    ? s.append(EMPTY_QUALIFIER)
                                    : s)
                            .toList();
                }

                final Tuple2<String, Boolean> columnFieldTP = Tuple.of(propInfo.name, hasColumnAnnotation);
                propColumnFieldTPs.put(propInfo.name, columnFieldTP);

                for (final String columnFamilyName : columnFamilyNames) {
                    Map<String, Tuple2<String, Boolean>> columnFieldMap = familyColumnFieldNameMapTP._1.get(columnFamilyName);

                    if (columnFieldMap == null) {
                        columnFieldMap = new HashMap<>(columnNames.size());
                        familyColumnFieldNameMapTP._1.put(columnFamilyName, columnFieldMap);
                    }

                    for (final String columnName : columnNames) {
                        if (columnName.isEmpty() && propInfo.type.isBean() && !hasColumnAnnotation) {
                            // A nested bean's empty qualifier is only a fallback; it must not displace the real owner.
                            columnFieldMap.putIfAbsent(columnName, columnFieldTP);
                        } else if (hasFixedColumnFamily && !hasColumnAnnotation && !columnName.equals(propInfo.name)
                                && (columnFieldMap.containsKey(columnName) || (finalFamilyColumnFieldNameMapTP._2.containsKey(columnName)
                                        && isNestedBeanQualifier(entityInfo, defaultColumnFamilyName, columnFamilyName, columnName)))) {
                            // A qualifier variant never displaces a qualifier another property registered in this family. A variant
                            // that only another family uses (formerly always dropped) is kept, unless a flattened nested bean of this
                            // family may be written with the same qualifier: such a cell is still routed to the nested bean, as before.
                            continue;
                        } else {
                            columnFieldMap.put(columnName, columnFieldTP);
                        }
                    }
                }

                // An unannotated scalar is written to (formatName(name, policy), empty qualifier). When an earlier property
                // already registered that family name, the variant family was dropped as a whole and a mapper using that
                // policy lost the cell it wrote itself. Claim just that coordinate (after all properties are registered, below).
                if (!hasColumnAnnotation && !propInfo.type.isBean()) {
                    for (final String columnFamilyName : claimedFamilyNameVariants) {
                        familyVariantClaims.add(Tuple.of(columnFamilyName, columnFieldTP));
                    }
                }

                // This map resolves the qualifiers of a FLATTENED nested bean, whose properties all share one family on write,
                // so here a qualifier variant still must not hijack a name registered by ANY earlier property.
                for (final String columnName : columnNames) {
                    if (!hasFixedColumnFamily || hasColumnAnnotation || columnName.isEmpty() || columnName.equals(propInfo.name)
                            || !familyColumnFieldNameMapTP._2.containsKey(columnName)) {
                        familyColumnFieldNameMapTP._2.put(columnName, propInfo.name);
                    }
                }
            }

            // The claimed coordinate is taken when it is free, or held by a nested bean's empty-qualifier fallback (which skips
            // an empty qualifier anyway) only if that bean is the family's sole nested bean and keeps another entry there: once
            // the fallback is a scalar, toValue finds a nested bean only through its other entries (findNestedBeanOwner), so taking it
            // otherwise lost the whole bean or routed its cells to another nested bean of the family. Done after the loop so
            // a later property cannot change the entries this decision is based on.
            for (final Tuple2<String, Tuple2<String, Boolean>> claim : familyVariantClaims) {
                final Map<String, Tuple2<String, Boolean>> columnFieldMap = familyColumnFieldNameMapTP._1.get(claim._1);
                final Tuple2<String, Boolean> existing = columnFieldMap.get(EMPTY_QUALIFIER);

                if (existing == null || isSoleRoutableNestedBeanFallback(entityInfo, columnFieldMap, existing)) {
                    columnFieldMap.put(EMPTY_QUALIFIER, claim._2);
                }
            }

            // WHY: a @Column property and a flattened nested bean without a fixed family are written to (formatName(name, policy),
            // the @Column name or each nested qualifier); under a policy whose family variant an earlier property had registered,
            // the variant was dropped as a whole and the property lost its own cells, as the unannotated scalar above did. More
            // generally, a cell with no entry of its own reached a nested bean of its family only through the family's fallback,
            // which could pick a bean that never writes it. So every non-empty qualifier that has no entry in its family and is
            // written there by exactly one property, under any naming policy (as AnyPut.create writes), is routed to that
            // property (_3); a nested bean only when the qualifier reads back into the nested property that writes it. Any
            // other written cell (two or more properties write it, under the same or different policies, or its one writer
            // would not read it back) is marked CONTESTED_CELL_TP and keeps the routing it had (see toValue). Done after every
            // other registration.
            // WHY the row key is left out of the writers: AnyPut.create never writes the row-key property, which getCellWriterMap
            // lists like any other, so a cell it shared with one other property was marked contested, and that property could not
            // read back a cell only it writes. The row key resolved so far is used (registerRowKeyProperty clears this cache, so a
            // new row key rebuilds the map); a cell then written by no property gets no _3 entry and toValue routes it as unwritten.
            final Method resolvedRowKeySetMethod = classRowKeySetMethodPool.get(entityClass);
            final Method rowKeySetMethod = resolvedRowKeySetMethod == ClassUtil.SENTINEL_METHOD ? null : resolvedRowKeySetMethod;

            for (final Map.Entry<String, Map<String, List<PropInfo>>> familyEntry : getCellWriterMap(entityInfo, defaultColumnFamilyName).entrySet()) {
                final String columnFamilyName = familyEntry.getKey();
                final Map<String, Tuple2<String, Boolean>> columnFieldMap = familyColumnFieldNameMapTP._1.get(columnFamilyName);

                for (final Map.Entry<String, List<PropInfo>> qualifierEntry : familyEntry.getValue().entrySet()) {
                    final String qualifier = qualifierEntry.getKey();

                    if (qualifier.isEmpty() || columnFieldMap == null || columnFieldMap.containsKey(qualifier)) {
                        continue;
                    }

                    final List<PropInfo> writers = new ArrayList<>(qualifierEntry.getValue().size());

                    for (final PropInfo cellWriter : qualifierEntry.getValue()) {
                        if (rowKeySetMethod == null || !rowKeySetMethod.equals(cellWriter.setMethod)) {
                            writers.add(cellWriter);
                        }
                    }

                    if (writers.isEmpty()) {
                        continue;
                    }

                    final PropInfo writer = writers.size() == 1 ? writers.get(0) : null;
                    final boolean isSoleWriter = writer != null
                            && (!isFlattenedNestedBean(writer) || readsBackIntoWriter(writer, defaultColumnFamilyName, columnFamilyName, qualifier));

                    familyColumnFieldNameMapTP._3.computeIfAbsent(columnFamilyName, k -> new HashMap<>())
                            .put(qualifier, isSoleWriter ? propColumnFieldTPs.get(writer.name) : CONTESTED_CELL_TP);
                }
            }

            classFamilyColumnFieldNamePool.put(entityClass, familyColumnFieldNameMapTP);
        }

        return familyColumnFieldNameMapTP;
    }

    /**
     * Returns whether the given {@link ColumnFamily} annotation carries a usable family name.
     *
     * @param columnFamily the annotation to inspect; may be {@code null}
     * @return {@code true} if {@code columnFamily} is not {@code null} and its {@code value}
     *         is not empty, {@code false} otherwise
     */
    static boolean hasColumnFamilyValue(final ColumnFamily columnFamily) {
        return columnFamily != null && Strings.isNotEmpty(columnFamily.value());
    }

    private static boolean isNestedBeanFallback(final BeanInfo entityInfo, final Tuple2<String, Boolean> columnFieldTP) {
        final PropInfo propInfo = columnFieldTP._2 ? null : entityInfo.getPropInfo(columnFieldTP._1);

        return propInfo != null && propInfo.type.isBean();
    }

    // Whether fallbackTP is a nested bean's empty-qualifier fallback that toValue still reaches through another entry of the
    // family (columnFieldMap), with no other nested bean in the family competing for its qualifiers in toValue's search.
    private static boolean isSoleRoutableNestedBeanFallback(final BeanInfo entityInfo, final Map<String, Tuple2<String, Boolean>> columnFieldMap,
            final Tuple2<String, Boolean> fallbackTP) {
        if (!isNestedBeanFallback(entityInfo, fallbackTP)) {
            return false;
        }

        boolean hasOtherEntry = false;

        for (final Map.Entry<String, Tuple2<String, Boolean>> entry : columnFieldMap.entrySet()) {
            final Tuple2<String, Boolean> columnFieldTP = entry.getValue();

            if (entry.getKey().isEmpty()) {
                continue;
            } else if (columnFieldTP._1.equals(fallbackTP._1)) {
                hasOtherEntry = true;
            } else if (!columnFieldTP._2) {
                final PropInfo propInfo = entityInfo.getPropInfo(columnFieldTP._1);

                if (propInfo != null && propInfo.jsonXmlType.isBean()) {
                    return false;
                }
            }
        }

        return hasOtherEntry;
    }

    // Whether a nested bean of entityInfo that is flattened into columnFamilyName may write qualifier under some naming
    // policy. Reads only the bean metadata (never getFamilyColumnFieldNameMap), so a self-referencing bean cannot recurse.
    private static boolean isNestedBeanQualifier(final BeanInfo entityInfo, final String defaultColumnFamilyName, final String columnFamilyName,
            final String qualifier) {
        for (final PropInfo propInfo : entityInfo.propInfoList) {
            if (!propInfo.jsonXmlType.isBean() || propInfo.columnName.isPresent()) {
                continue;
            }

            final ColumnFamily propColumnFamilyAnno = propInfo.getAnnotation(ColumnFamily.class);
            boolean inFamily = false;

            if (hasColumnFamilyValue(propColumnFamilyAnno)) {
                inFamily = propColumnFamilyAnno.value().equals(columnFamilyName);
            } else if (Strings.isNotEmpty(defaultColumnFamilyName)) {
                inFamily = defaultColumnFamilyName.equals(columnFamilyName);
            } else {
                for (final NamingPolicy namingPolicy : NamingPolicy.values()) {
                    inFamily = inFamily || formatName(propInfo.name, namingPolicy).equals(columnFamilyName);
                }
            }

            if (inFamily) {
                for (final PropInfo nestedPropInfo : ParserUtil.getBeanInfo(propInfo.jsonXmlType.javaType()).propInfoList) {
                    if (nestedPropInfo.columnName.isPresent()) {
                        if (nestedPropInfo.columnName.get().equals(qualifier)) {
                            return true;
                        }
                    } else {
                        for (final NamingPolicy namingPolicy : NamingPolicy.values()) {
                            if (formatName(nestedPropInfo.name, namingPolicy).equals(qualifier)) {
                                return true;
                            }
                        }
                    }
                }
            }
        }

        return false;
    }

    // Whether AnyPut.create flattens propInfo: a bean-typed property without @Column, written as one cell per nested property.
    private static boolean isFlattenedNestedBean(final PropInfo propInfo) {
        return propInfo.jsonXmlType.isBean() && !propInfo.columnName.isPresent();
    }

    // The column family AnyPut.create writes propInfo to under namingPolicy.
    private static String getWrittenColumnFamily(final PropInfo propInfo, final String defaultColumnFamilyName, final NamingPolicy namingPolicy) {
        final ColumnFamily propColumnFamilyAnno = propInfo.getAnnotation(ColumnFamily.class);

        return hasColumnFamilyValue(propColumnFamilyAnno) ? propColumnFamilyAnno.value()
                : Strings.isNotEmpty(defaultColumnFamilyName) ? defaultColumnFamilyName : formatName(propInfo.name, namingPolicy);
    }

    // family -> qualifier -> the properties of entityInfo that AnyPut.create writes that cell for under some naming policy (each
    // once, in declaration order). Mirrors AnyPut.create's choice of family and qualifier; reads only the bean metadata. The
    // row-key property, which AnyPut.create skips, is listed too (it may change through registerRowKeyProperty):
    // getFamilyColumnFieldNameMap leaves the resolved row key out of each cell's writers, and toValue treats a cell recorded for
    // the row key alone (in a map built concurrently with the row key's registration) as written by no property.
    private static Map<String, Map<String, List<PropInfo>>> getCellWriterMap(final BeanInfo entityInfo, final String defaultColumnFamilyName) {
        final Map<String, Map<String, List<PropInfo>>> cellWriterMap = new HashMap<>();

        for (final PropInfo propInfo : entityInfo.propInfoList) {
            final ColumnFamily propColumnFamilyAnno = propInfo.getAnnotation(ColumnFamily.class);
            final boolean hasFixedColumnFamily = hasColumnFamilyValue(propColumnFamilyAnno) || Strings.isNotEmpty(defaultColumnFamilyName);
            final List<PropInfo> nestedPropInfos = isFlattenedNestedBean(propInfo) ? ParserUtil.getBeanInfo(propInfo.jsonXmlType.javaType()).propInfoList
                    : null;

            for (final NamingPolicy namingPolicy : NamingPolicy.values()) {
                final Map<String, List<PropInfo>> qualifierWriterMap = cellWriterMap
                        .computeIfAbsent(getWrittenColumnFamily(propInfo, defaultColumnFamilyName, namingPolicy), k -> new HashMap<>());

                if (nestedPropInfos != null) {
                    for (final PropInfo nestedPropInfo : nestedPropInfos) {
                        addCellWriter(qualifierWriterMap,
                                nestedPropInfo.columnName.isPresent() ? nestedPropInfo.columnName.get() : formatName(nestedPropInfo.name, namingPolicy),
                                propInfo);
                    }
                } else {
                    addCellWriter(qualifierWriterMap, propInfo.columnName.isPresent() ? propInfo.columnName.get()
                            : hasFixedColumnFamily ? formatName(propInfo.name, namingPolicy) : EMPTY_QUALIFIER, propInfo);
                }
            }
        }

        return cellWriterMap;
    }

    private static void addCellWriter(final Map<String, List<PropInfo>> qualifierWriterMap, final String qualifier, final PropInfo propInfo) {
        final List<PropInfo> writers = qualifierWriterMap.computeIfAbsent(qualifier, k -> new ArrayList<>(1));

        if (!writers.contains(propInfo)) {
            writers.add(propInfo);
        }
    }

    // Whether a cell (columnFamilyName, qualifier) that the flattened nested bean propInfo writes reads back into the nested
    // property that writes it: exactly one nested property writes that qualifier under the policies that put propInfo in
    // that family, and the nested bean's qualifier map resolves the qualifier to it, as toValue resolves it.
    private static boolean readsBackIntoWriter(final PropInfo propInfo, final String defaultColumnFamilyName, final String columnFamilyName,
            final String qualifier) {
        final BeanInfo nestedBeanInfo = ParserUtil.getBeanInfo(propInfo.jsonXmlType.javaType());
        PropInfo nestedWriter = null;

        for (final NamingPolicy namingPolicy : NamingPolicy.values()) {
            if (getWrittenColumnFamily(propInfo, defaultColumnFamilyName, namingPolicy).equals(columnFamilyName)) {
                for (final PropInfo nestedPropInfo : nestedBeanInfo.propInfoList) {
                    if (qualifier
                            .equals(nestedPropInfo.columnName.isPresent() ? nestedPropInfo.columnName.get() : formatName(nestedPropInfo.name, namingPolicy))) {
                        if (nestedWriter != null && !nestedWriter.name.equals(nestedPropInfo.name)) {
                            return false;
                        }

                        nestedWriter = nestedPropInfo;
                    }
                }
            }
        }

        final PropInfo readPropInfo = nestedWriter == null ? null
                : nestedBeanInfo.getPropInfo(getNestedColumnFieldNameMap(nestedBeanInfo).getOrDefault(qualifier, qualifier));

        return readPropInfo != null && readPropInfo.name.equals(nestedWriter.name);
    }

    // The qualifier -> property map (_2) that getFamilyColumnFieldNameMap builds for nestedBeanInfo, computed the same way
    // from the bean metadata alone, so a self-referencing nested bean cannot recurse into getFamilyColumnFieldNameMap.
    private static Map<String, String> getNestedColumnFieldNameMap(final BeanInfo nestedBeanInfo) {
        final ColumnFamily defaultColumnFamily = nestedBeanInfo.getAnnotation(ColumnFamily.class);
        final String defaultColumnFamilyName = hasColumnFamilyValue(defaultColumnFamily) ? getAnnotatedColumnFamily(defaultColumnFamily) : null;
        final Map<String, String> columnFieldNameMap = new HashMap<>(nestedBeanInfo.propInfoList.size());

        for (final PropInfo propInfo : nestedBeanInfo.propInfoList) {
            final ColumnFamily propColumnFamilyAnno = propInfo.getAnnotation(ColumnFamily.class);
            final boolean hasFixedColumnFamily = hasColumnFamilyValue(propColumnFamilyAnno) || Strings.isNotEmpty(defaultColumnFamilyName);
            final boolean hasColumnAnnotation = propInfo.columnName.isPresent();
            final List<String> columnNames = new ArrayList<>();

            if (hasColumnAnnotation) {
                columnNames.add(propInfo.columnName.get());
            } else {
                for (final NamingPolicy namingPolicy : NamingPolicy.values()) {
                    final String columnName = formatName(propInfo.name, namingPolicy);

                    if (hasFixedColumnFamily || columnName.equals(propInfo.name) || !columnFieldNameMap.containsKey(columnName)) {
                        columnNames.add(columnName);
                    }
                }

                if (propInfo.type.isBean() || (Strings.isEmpty(defaultColumnFamilyName) && !hasColumnFamilyValue(propColumnFamilyAnno))) {
                    columnNames.add(EMPTY_QUALIFIER);
                }
            }

            for (final String columnName : columnNames) {
                if (!hasFixedColumnFamily || hasColumnAnnotation || columnName.isEmpty() || columnName.equals(propInfo.name)
                        || !columnFieldNameMap.containsKey(columnName)) {
                    columnFieldNameMap.put(columnName, propInfo.name);
                }
            }
        }

        return columnFieldNameMap;
    }

    // The flattened nested-bean properties that hold an entry (other than a @Column one) in a family's map, in declaration order.
    private static List<Tuple2<String, Boolean>> getNestedBeanTPs(final BeanInfo entityInfo, final Map<String, Tuple2<String, Boolean>> columnFieldMap) {
        final Map<String, Tuple2<String, Boolean>> propNameTPMap = new HashMap<>();

        for (final Tuple2<String, Boolean> columnFieldTP : columnFieldMap.values()) {
            if (!columnFieldTP._2) {
                propNameTPMap.putIfAbsent(columnFieldTP._1, columnFieldTP);
            }
        }

        final List<Tuple2<String, Boolean>> nestedBeanTPs = new ArrayList<>();

        for (final PropInfo propInfo : entityInfo.propInfoList) {
            final Tuple2<String, Boolean> columnFieldTP = propNameTPMap.get(propInfo.name);

            if (columnFieldTP != null && propInfo.jsonXmlType.isBean()) {
                nestedBeanTPs.add(columnFieldTP);
            }
        }

        return nestedBeanTPs;
    }

    // The nested bean of a family that receives a qualifier that has no entry of its own and that no property writes: the first
    // one (in declaration order) with a nested property of exactly that name or @Column name, else the first one whose qualifier
    // map knows it as a naming-policy variant, else null. (A written cell is routed by _3 or, when contested, as it always was.)
    private static Tuple2<String, Boolean> findNestedBeanOwner(final BeanInfo entityInfo, final List<Tuple2<String, Boolean>> nestedBeanTPs,
            final String qualifier) {
        for (final Tuple2<String, Boolean> nestedBeanTP : nestedBeanTPs) {
            for (final PropInfo nestedPropInfo : ParserUtil.getBeanInfo(entityInfo.getPropInfo(nestedBeanTP._1).jsonXmlType.javaType()).propInfoList) {
                if (qualifier.equals(nestedPropInfo.columnName.isPresent() ? nestedPropInfo.columnName.get() : nestedPropInfo.name)) {
                    return nestedBeanTP;
                }
            }
        }

        for (final Tuple2<String, Boolean> nestedBeanTP : nestedBeanTPs) {
            if (getFamilyColumnFieldNameMap(entityInfo.getPropInfo(nestedBeanTP._1).jsonXmlType.javaType())._2.containsKey(qualifier)) {
                return nestedBeanTP;
            }
        }

        return null;
    }

    private static String getAnnotatedColumnFamily(final ColumnFamily defaultColumnFamilyAnno) {
        return N.checkArgNotEmpty(defaultColumnFamilyAnno.value(), "Column Family can't be null or empty");
    }

    /**
     * Reads every {@link Result} from {@code resultScanner}, converts each into
     * {@code targetType}, and returns them as a {@link List}.
     *
     * <p>Equivalent to {@code toList(resultScanner, 0, Integer.MAX_VALUE, targetType)}.
     * The scanner is always closed (via {@link IOUtil#closeQuietly(AutoCloseable)})
     * before this method returns, even on exception.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (Table table = executor.getTable("users")) {              // throws UncheckedIOException
     *     ResultScanner scanner = table.getScanner(new Scan());     // throws IOException
     *     List<User> users = HBaseExecutor.toList(scanner, User.class);  // scanner is closed inside toList
     * }
     *
     * // A null scanner is rejected before conversion metadata is prepared
     * HBaseExecutor.toList((ResultScanner) null, User.class);       // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param resultScanner the HBase result scanner to drain; must not be {@code null}
     * @param targetType the target class — a JavaBean class or a single-value type
     *                    (e.g. {@code String}, {@code Integer}, {@code Date}); must not be {@code null}
     * @return a list of converted objects; empty results, including cursor-only progress
     *         notifications, are skipped
     * @throws IllegalArgumentException if {@code resultScanner} or {@code targetType} is {@code null}, a nonempty row is requested as a
     *         {@link Map}, a scalar row contains more than one cell, or the target bean has multiple row-key properties, an unsupported row-key
     *         type, or a row-key property without both a getter and setter
     * @throws UncheckedIOException if reading from {@code resultScanner} fails with an {@link IOException}
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     * @see #toList(ResultScanner, int, int, Class)
     */
    public static <T> List<T> toList(final ResultScanner resultScanner, final Class<T> targetType)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        return toList(resultScanner, 0, Integer.MAX_VALUE, targetType);
    }

    /**
     * Reads a windowed range of results from {@code resultScanner}, converts each into
     * {@code targetType}, and returns them as a {@link List}.
     *
     * <p>The first {@code offset} data-bearing results are read and discarded; up to
     * {@code count} subsequent data-bearing results are converted via the per-row mapping for
     * {@code targetType}. Empty results are ignored. In particular, cursor-only progress
     * notifications produced by a scan with cursor results enabled neither consume the offset
     * nor appear in the returned list.
     * The scanner is always closed (via {@link IOUtil#closeQuietly(AutoCloseable)})
     * before this method returns, even on exception.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Skip the first 50 results, then take up to 100
     * List<User> users = HBaseExecutor.toList(scanner, 50, 100, User.class);  // scanner closed inside toList
     *
     * // count == 0 reads (and discards) the first 50 rows, then returns an empty list
     * List<User> none = HBaseExecutor.toList(scanner2, 50, 0, User.class);    // returns [] (empty list)
     *
     * // A negative offset or count is rejected up front
     * HBaseExecutor.toList(scanner3, -1, 100, User.class);   // throws IllegalArgumentException
     * HBaseExecutor.toList(scanner4, 0, -1, User.class);     // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param resultScanner the HBase result scanner to process; must not be {@code null} unless both
     *                    {@code offset} and {@code count} are zero
     * @param offset the number of data-bearing results to skip from the beginning; must be non-negative
     * @param count the maximum number of data-bearing results to convert; must be non-negative
     * @param targetType the target class — a JavaBean class or a single-value type
     *                    (e.g. {@code String}, {@code Integer}, {@code Date}); must not be {@code null}
     * @return a list of converted objects from the requested window
     * @throws IllegalArgumentException if {@code offset} or {@code count} is negative; if {@code resultScanner} is {@code null} and either
     *         {@code offset} or {@code count} is positive; if {@code targetType} is {@code null}; or if a nonempty row is
     *         requested as a {@link Map}, a scalar row contains more than one cell, or the target bean has multiple row-key properties, an
     *         unsupported row-key type, or a row-key property without both a getter and setter
     * @throws UncheckedIOException if reading from {@code resultScanner} fails with an {@link IOException}
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     */
    public static <T> List<T> toList(final ResultScanner resultScanner, int offset, int count, final Class<T> targetType)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        try {
            N.checkArgument(offset >= 0 && count >= 0, "Offset and count can't be negative");

            if (offset > 0 || count > 0) {
                N.checkArgNotNull(resultScanner, cs.resultScanner);
            }
            N.checkArgNotNull(targetType, cs.targetType);

            final Type<T> type = N.typeOf(targetType);
            // The Map clause is defensive (see resolveRowMapperMeta): N.typeOf already types every Map class as a non-bean.
            final boolean isBean = type.isBean() && !Map.class.isAssignableFrom(targetType);

            final BeanInfo entityInfo = isBean ? ParserUtil.getBeanInfo(targetType) : null;
            final Method rowKeySetMethod = isBean ? getRowKeySetMethod(targetType) : null;
            final Type<?> rowKeyType = getRowKeyType(entityInfo, rowKeySetMethod);
            final var familyMaps = isBean ? getFamilyColumnFieldNameMap(targetType) : null;
            final Map<String, Map<String, Tuple2<String, Boolean>>> familyFieldNameMap = familyMaps == null ? null : familyMaps._1;
            final Map<String, Map<String, Tuple2<String, Boolean>>> familySoleWriterTPMap = familyMaps == null ? null : familyMaps._3;

            final List<T> resultList = new ArrayList<>();

            Result result = null;

            while (offset > 0 && (result = resultScanner.next()) != null) {
                if (!result.isEmpty()) {
                    offset--;
                }
            }

            while (count > 0 && (result = resultScanner.next()) != null) {
                if (!result.isEmpty()) {
                    resultList.add(toValue(type, entityInfo, rowKeySetMethod, rowKeyType, familyFieldNameMap, familySoleWriterTPMap, result));
                    count--;
                }
            }

            return resultList;

        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            IOUtil.closeQuietly(resultScanner);
        }
    }

    /**
     * Converts an in-memory list of HBase {@link Result}s into entities of {@code targetType}.
     *
     * <p>Each element of {@code results} is converted using the same per-row mapping as
     * {@link #toEntity(Result, Class)}. Elements for which {@link Result#isEmpty()} is
     * {@code true} are skipped, so the returned list may be shorter than {@code results}
     * and is not necessarily index-aligned with it.</p>
     *
     * @param <T> the target type for conversion
     * @param results the HBase results to convert; must not be {@code null}
     * @param targetType the target class — a JavaBean class or a single-value type
     *                    (e.g. {@code String}, {@code Integer}, {@code Date})
     * @return a list of converted entities; empty results are skipped
     * @throws IllegalArgumentException if {@code results} or {@code targetType} is {@code null}; also if the target bean declares multiple
     *         row-key properties, an unsupported row-key type, or a row-key property without a getter and setter; also if a nonempty result is
     *         requested as a {@link Map} or a scalar result contains more than one cell
     * @throws NullPointerException if {@code results} contains a {@code null} element
     * @throws UncheckedIOException if reading cells from any result fails with an {@link IOException}
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     */
    static <T> List<T> toList(final List<Result> results, final Class<T> targetType)
            throws IllegalArgumentException, NullPointerException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(results, cs.results);
        N.checkArgNotNull(targetType, cs.targetType);

        final Type<T> type = N.typeOf(targetType);
        // The Map clause is defensive (see resolveRowMapperMeta): N.typeOf already types every Map class as a non-bean.
        final boolean isBean = type.isBean() && !Map.class.isAssignableFrom(targetType);

        final BeanInfo entityInfo = isBean ? ParserUtil.getBeanInfo(targetType) : null;
        final Method rowKeySetMethod = isBean ? getRowKeySetMethod(targetType) : null;
        final Type<?> rowKeyType = getRowKeyType(entityInfo, rowKeySetMethod);
        final var familyMaps = isBean ? getFamilyColumnFieldNameMap(targetType) : null;
        final Map<String, Map<String, Tuple2<String, Boolean>>> familyFieldNameMap = familyMaps == null ? null : familyMaps._1;
        final Map<String, Map<String, Tuple2<String, Boolean>>> familySoleWriterTPMap = familyMaps == null ? null : familyMaps._3;

        final List<T> resultList = new ArrayList<>(results.size());

        try {
            for (final Result result : results) {
                if (result.isEmpty()) {
                    continue;
                }

                resultList.add(toValue(type, entityInfo, rowKeySetMethod, rowKeyType, familyFieldNameMap, familySoleWriterTPMap, result));
            }
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }

        return resultList;
    }

    /**
     * Converts a single HBase {@link Result} into an instance of {@code targetType}.
     *
     * <p>For JavaBean target classes this performs full object-relational mapping: the
     * row-key cell (if a row-key setter is registered or discovered via {@code @Id})
     * populates the row-key property, and each subsequent cell is matched to a bean
     * property using the entity's column-family/qualifier mapping. Cells whose family,
     * qualifier, or field name cannot be resolved are silently ignored without creating nested
     * bean instances, and so are cells of read-only properties - no setter and no writable field, such as a
     * getter-only computed property or a field-backed getter-only property under {@code @AccessFieldByMethod} - whose
     * values {@link AnyPut#create(Object)} writes but which cannot be assigned. Only that write path decides: a
     * {@code @JsonXmlField(direction = SERIALIZE_ONLY)} property that has a setter is still written on read (as in
     * DynamoDB item mapping), and a read-only property is still skipped when its field declares
     * {@code DESERIALIZE_ONLY}. The one exception is a read-only mutable nested bean that is flattened into its own column
     * family (the family is the nested bean property, the qualifiers are its properties) and held by a field. A field-backed
     * property is read-only only under {@code @AccessFieldByMethod} (on the field or the class) and without a setter. The
     * cells are written into the instance its field holds, which needs no setter, whatever its getter returns (a getter that
     * returns a copy, or builds a new view on each call, would hand out an instance the property cannot be assigned); when
     * the field holds {@code null} the whole family is skipped and the rest of the row is still read (a read-only immutable
     * nested bean cannot be filled in place, so its family is always skipped). Where the field cannot be made accessible (a
     * class of a module that does not open its package), its getter is read instead, and the cells are lost if that returns
     * a copy. Without {@code @AccessFieldByMethod} a field-backed property is not read-only: it is read through its field, whatever
     * its getter returns, so the instance the field holds is filled in place. Otherwise, too, a flattened mutable nested bean
     * that the property of a mutable entity already holds is filled in place (the instance the property returns at the row's
     * first cell of that bean: its field's, or its getter's when it has no field or is under {@code @AccessFieldByMethod}; if
     * the property returns another instance after the last cell, as such a getter that copies or builds a new view on each
     * call does, the filled one is assigned to it through its setter), and any other flattened nested bean is created for
     * the row and assigned to its property once, after the last cell of the row, so a setter or builder method that copies
     * its argument receives it complete. Such a nested bean may be immutable (a record, or a bean built through its
     * constructor or builder): it is built from its cells, and a nested property without a cell gets its default value or,
     * only when the owning entity is mutable, the value it has in the instance the property already holds (the nested
     * value that the builder or constructor of an immutable entity starts with is not consulted). A generic nested bean is read with the type arguments its property declares (the {@code R right} of a
     * {@code Pair<String, Integer>} property is read as an {@code Integer}); one declared with a wildcard or an unresolved
     * type variable is read as its class declares it. A read-only nested bean mapped as a single {@code @Column} cell is
     * skipped like any other read-only property. A cell whose column maps to the row-key property is ignored too: that
     * property always receives the key of the row, decoded as the property's type (for one declared with a type variable
     * of a generic superclass, as the type {@code targetType} binds it to). A property without a cell, such
     * as one that was {@code null} or an empty value wrapper (empty {@code Optional}/{@code Nullable}/{@code OptionalInt}
     * and the like, a {@code Holder} of {@code null}) when {@link AnyPut#create(Object)} wrote the row, is not assigned and
     * keeps the value a new instance has. An empty qualifier maps a
     * scalar property stored directly in its family; it does not select a property inside a
     * flattened nested bean. A bean property declared as {@link HBaseColumn} receives the newest cell.
     * Properties declared as {@code Collection<HBaseColumn>} or {@code Map<?, HBaseColumn>} accumulate versioned values
     * and receive the completed container after the row is read. A map holds each version under the cell's timestamp
     * converted to the key type it declares ({@code String} keys hold its decimal text, {@code Date} keys that instant, and so
     * on; a sorted map keeps version order): see the class documentation, "Versioned properties", for the conversions and the
     * key types that fail. Standard {@link CopyOnWriteArrayList} containers are filled in bulk to avoid
     * copying all previously collected versions for each cell, and an {@link ArrayBlockingQueue} is created with a capacity
     * of exactly the versions read.</p>
     *
     * <p>A cell whose qualifier has no mapping of its own in its family (such as a flattened nested property's) is read into
     * the only property that {@link AnyPut#create(Object, NamingPolicy)} writes that cell for under any naming policy. A cell
     * that several properties can write (under the same or different naming policies) is ambiguous: the value it holds belongs
     * to whichever of them was written to it, so it is routed as in earlier versions, to the family's first nested bean when
     * that bean knows the qualifier, else to another nested bean of the family that knows it (in no specified order), and
     * only one of the writers can read it back. A cell that no property writes goes to the first declared nested bean with
     * a nested property of exactly that name or {@code @Column} name, else to the first declared one that has the qualifier
     * as a naming-policy variant of a nested property.</p>
     *
     * <p>For single-value target types the {@link Result} must contain exactly one cell,
     * whose value is decoded into {@code T} — via {@link Type#valueOf(String)} for text-decoded
     * types, while {@code byte[]} and {@link ByteBuffer} targets receive a copy of the raw cell
     * bytes; a result with more cells triggers {@link IllegalArgumentException}. Map target types
     * are explicitly rejected.</p>
     *
     * <p>Conversion reads the cells through {@code result.cellScanner()}, which resets and then
     * advances the {@link Result}'s single internal cell cursor; the same {@code Result} instance
     * can be converted repeatedly, but not concurrently from several threads.</p>
     *
     * <p>Entity-class requirements:</p>
     * <ul>
     *   <li>JavaBean conventions (getters/setters); an immutable bean (a record, or a bean built through its constructor
     *       or builder) is supported as a target without a row-key property, whose properties are passed to its
     *       constructor or builder</li>
     *   <li>{@code @ColumnFamily} / {@code @Column} for custom mapping; without them,
     *       field names become column-family names with empty qualifiers (or are flattened
     *       for nested bean fields)</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Result result = table.get(new Get(Bytes.toBytes("user123")));
     * User user = HBaseExecutor.toEntity(result, User.class);   // mapped entity, or null if result is empty
     *
     * // Single-cell single-value extraction (the Result must hold exactly one cell)
     * Result nameCell = table.get(new Get(Bytes.toBytes("user123")).addColumn(Bytes.toBytes("info"), Bytes.toBytes("name")));
     * String name = HBaseExecutor.toEntity(nameCell, String.class);
     *
     * // An empty Result yields the target type's default value (null for a bean type)
     * User none = HBaseExecutor.toEntity(Result.EMPTY_RESULT, User.class);   // returns null
     *
     * // Map target types are rejected (the check runs even for an empty Result)
     * HBaseExecutor.toEntity(Result.EMPTY_RESULT, Map.class);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param <T> the target type
     * @param result the HBase Result to convert; must not be {@code null}
     * @param targetType the target class — a JavaBean class with getter/setter methods or a
     *                    single-value type (e.g. {@code String}, {@code Integer}, {@code Date}).
     *                    {@link Map} types are not supported. Must not be {@code null}.
     * @return the converted entity, or the type's default value if the result is empty
     * @throws IllegalArgumentException if {@code result} or {@code targetType} is {@code null}, {@code targetType} is a {@link Map}, a scalar
     *         result contains more than one cell, or the target bean declares multiple row-key properties, an unsupported row-key type, or a
     *         row-key property without both a getter and setter; also if a cell of a versioned {@code Map} property is read whose key
     *         type cannot hold its version (an unsupported key type, or a version out of range of an {@code Integer} key and the like)
     * @throws UncheckedIOException if reading cells from {@code result} fails with an {@link IOException}
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     * @see Result
     */
    public static <T> T toEntity(final Result result, final Class<T> targetType) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(result, cs.result);

        return toValue(result, targetType);
    }

    /**
     * Package-private entry point that converts a single HBase {@link Result} to
     * {@code targetType}, returning the {@link Type#defaultValue()} for empty results.
     *
     * <p>Used internally by {@link #toEntity(Result, Class)} and the per-table {@code get}
     * overloads. Wraps any {@link IOException} from the result's cell scanner in
     * {@link UncheckedIOException}.</p>
     *
     * @param <T> the target type for conversion
     * @param result the HBase Result to convert; must not be {@code null}
     * @param targetType the target class — a JavaBean class or a single-value type
     *                    (e.g. {@code String}, {@code Integer}, {@code Date}); must not be {@code null}
     * @return the converted entity, or the type's default value if the result is empty
     * @throws IllegalArgumentException if {@code result} or {@code targetType} is {@code null}, {@code targetType} is a {@link Map}, a scalar
     *         result contains more than one cell, or the target bean declares multiple row-key properties, an unsupported row-key type, or a
     *         row-key property without both a getter and setter
     * @throws UncheckedIOException if reading cells from {@code result} fails with an {@link IOException}
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     */
    static <T> T toValue(final Result result, final Class<T> targetType) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(result, cs.result);
        N.checkArgNotNull(targetType, cs.targetType);

        final Type<T> type = N.typeOf(targetType);

        try {
            return toValue(result, targetType, type);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Converts one result using its resolved target type, preparing bean metadata when needed.
     *
     * @param <T> the converted value type
     * @param result the result whose cells are read
     * @param targetType the target class used to resolve bean metadata
     * @param type the resolved target type
     * @return the converted value, or the type's default value for an empty result
     * @throws NullPointerException if {@code type} or {@code result} is {@code null}
     * @throws IllegalArgumentException if the target is a map, a scalar result contains more than one cell,
     *         or the bean declares multiple row-key properties, a row-key type containing {@code HBaseColumn},
     *         or a row-key property without both a getter and setter
     * @throws IOException if advancing the result's cell scanner fails
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     */
    private static <T> T toValue(final Result result, final Class<T> targetType, final Type<T> type)
            throws NullPointerException, IllegalArgumentException, IOException, RuntimeException {
        // The isAssignableFrom clause is defensive (see resolveRowMapperMeta).
        if (type.isMap() || Map.class.isAssignableFrom(targetType)) {
            throw new IllegalArgumentException("Map type is not supported for HBase result conversion");
        }

        // Don't probe with result.advance() here: Result implements CellScanner with a single internal
        // cursor, and a probing advance() would leave the cursor consumed. After a full conversion the
        // cursor already sits at end-of-cells, so a second conversion of the same Result would throw
        // NoSuchElementException from Result.advance(). A non-empty Result always has at least one cell,
        // and both branches below reset the cursor via result.cellScanner() before reading.
        if (result.isEmpty()) {
            return type.defaultValue();
        }

        if (type.isBean()) {
            final BeanInfo entityInfo = ParserUtil.getBeanInfo(targetType);
            final Method rowKeySetMethod = getRowKeySetMethod(targetType);
            final Type<?> rowKeyType = getRowKeyType(entityInfo, rowKeySetMethod);
            final var familyMaps = getFamilyColumnFieldNameMap(targetType);

            return toValue(type, entityInfo, rowKeySetMethod, rowKeyType, familyMaps._1, familyMaps._3, result);
        } else {
            final CellScanner cellScanner = result.cellScanner();

            if (!cellScanner.advance()) {
                return type.defaultValue();
            }

            final Cell cell = cellScanner.current();

            final T value = (T) getCellValue(cell, type);

            if (cellScanner.advance()) {
                final Cell extraCell = cellScanner.current();
                throw new IllegalArgumentException(
                        "Cannot convert a result with more than one cell to class: " + ClassUtil.getCanonicalClassName(type.javaType())
                                + ". Found unexpected extra column: " + getFamilyString(extraCell) + ":" + getQualifierString(extraCell));
            }

            return value;
        }
    }

    /**
     * Converts one result using previously resolved bean and column metadata.
     *
     * @param <T> the converted value type
     * @param type the resolved target type
     * @param entityInfo the bean metadata, required for a nonempty bean result
     * @param rowKeySetMethod the row-key setter, or {@code null} when no row-key property is mapped
     * @param rowKeyType the row-key value type, or {@code null} when no row-key property is mapped
     * @param familyFieldNameMap the family and qualifier mappings, required for a nonempty bean result
     * @param precomputedSoleWriterTPMap the pre-resolved sole-writer qualifier mappings, or {@code null} to resolve lazily
     * @param result the result whose cells are read
     * @return the converted value, or the type's default value for an empty result
     * @throws NullPointerException if {@code type} or {@code result} is {@code null}, or required bean metadata is absent
     * @throws IllegalArgumentException if the target is a map or a scalar result contains more than one cell
     * @throws IOException if advancing the result's cell scanner fails
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     */
    @SuppressWarnings({ "null", "rawtypes" })
    private static <T> T toValue(final Type<T> type, final BeanInfo entityInfo, final Method rowKeySetMethod, final Type<?> rowKeyType,
            final Map<String, Map<String, Tuple2<String, Boolean>>> familyFieldNameMap,
            final Map<String, Map<String, Tuple2<String, Boolean>>> precomputedSoleWriterTPMap, final Result result)
            throws NullPointerException, IllegalArgumentException, IOException, RuntimeException {
        // The isAssignableFrom clause is defensive (see resolveRowMapperMeta).
        if (type.isMap() || Map.class.isAssignableFrom(type.javaType())) {
            throw new IllegalArgumentException("Map type is not supported for HBase result conversion");
        }

        // Don't call result.advance() here as the empty check: a non-empty Result always has at least one cell,
        // and this method may be entered after the caller (3-arg toValue) already advanced the Result's internal
        // cell cursor. A second advance() would skip/consume the only cell of a single-cell Result and make it
        // look empty. Both branches below call result.cellScanner() which resets the cursor before reading.
        if (result.isEmpty()) {
            return type.defaultValue();
        }

        if (type.isBean()) {
            final Object entity = entityInfo.createBeanResult();
            final CellScanner cellScanner = result.cellScanner();

            Map<String, Map<String, Type<?>>> familyColumnValueTypeMap = null;
            Map<String, Map<String, Collection<HBaseColumn<?>>>> familyColumnCollectionMap = null;
            Map<String, Map<String, VersionedMapTarget>> familyColumnMapMap = null;

            // WHY boolean flag instead of `rowKey == null`: a row key that decodes to null (e.g. empty row bytes for an
            // Integer @Id) must still be decoded and assigned once per row rather than re-decoded on every remaining cell.
            boolean rowKeyInitialized = false;
            String family = null;
            String qualifier = null;
            String fieldName = null;
            PropInfo familyPropInfo = null;
            PropInfo prevNestedFamilyPropInfo = null;
            Class<?> propEntityClass = null;
            Map<String, String> propEntityColumnFieldNameMap = null;
            BeanInfo propBeanInfo = null;
            PropInfo columnPropInfo = null;
            Type<?> columnValueType = null;
            Map<String, Tuple2<String, Boolean>> familyTPMap = null;
            Tuple2<String, Boolean> familyTP = null;
            // family -> qualifiers of the columns a single-version property was assigned from (a later, older version is skipped)
            Map<String, Set<String>> assignedSingleVersionColumns = null;
            Map<String, Map<String, Tuple2<String, Boolean>>> familySoleWriterTPMap = precomputedSoleWriterTPMap;
            Map<String, List<Tuple2<String, Boolean>>> familyNestedBeanTPs = null;
            List<Tuple3<PropInfo, BeanInfo, Object>> nestedBeanResults = null;
            List<Tuple3<Object, PropInfo, Object>> versionedContainers = null;
            // family -> qualifier -> the whole type of a nested versioned property that earlier versions wrote as one text cell
            // (see legacyVersionedType)
            Map<String, Map<String, Type<?>>> familyLegacyTypeMap = null;
            Type<?> legacyType = null;
            boolean isContestedCell = false;

            Map<String, Type<?>> columnValueTypeMap = null;
            Collection<HBaseColumn<?>> columnColl = null;
            Map<String, Collection<HBaseColumn<?>>> columnCollectionMap = null;
            VersionedMapTarget columnMap = null;
            Map<String, VersionedMapTarget> columnMapMap = null;
            HBaseColumn<?> column = null;
            Cell prevCell = null;

            while (cellScanner.advance()) {
                final Cell cell = cellScanner.current();

                if (rowKeyType != null && !rowKeyInitialized) {
                    rowKeyInitialized = true;
                    Beans.setPropValue(entity, rowKeySetMethod, getRowKeyValue(cell, rowKeyType));
                }

                // The cells of a Result are sorted by family: decode a family once, not once per cell.
                family = prevCell != null && CellUtil.matchingFamily(prevCell, cell) ? family : getFamilyString(cell);
                qualifier = getQualifierString(cell);
                prevCell = cell;

                // `!= null` instead of `N.notEmpty(...)`: an empty legacy versioned container cell ("[]" / "{}") leaves
                // columnMap/columnColl registered but empty; older cell versions of the same column now append into that
                // existing container directly. This is an allocation cleanup, not a behaviour change: the N.notEmpty variant
                // fell through and registered a fresh container for the same property, which produced the same entity.
                columnMapMap = familyColumnMapMap == null ? null : familyColumnMapMap.get(family);

                if (columnMapMap != null) {
                    columnMap = columnMapMap.get(qualifier);

                    if (columnMap != null) {
                        columnValueType = familyColumnValueTypeMap.get(family).get(qualifier);
                        putVersions(decodeVersionedCell(cell, columnValueType, findLegacyType(familyLegacyTypeMap, family, qualifier)), columnMap);

                        continue;
                    }
                }

                // .....................................................................................
                columnCollectionMap = familyColumnCollectionMap == null ? null : familyColumnCollectionMap.get(family);

                if (columnCollectionMap != null) {
                    columnColl = columnCollectionMap.get(qualifier);

                    if (columnColl != null) {
                        columnValueType = familyColumnValueTypeMap.get(family).get(qualifier);
                        addVersions(decodeVersionedCell(cell, columnValueType, findLegacyType(familyLegacyTypeMap, family, qualifier)), columnColl);

                        continue;
                    }
                }

                // .....................................................................................
                familyTPMap = familyFieldNameMap.get(family);

                // ignore unknown column family.
                if (familyTPMap == null) {
                    continue;
                }

                familyTP = familyTPMap.get(qualifier);
                isContestedCell = false;

                if (familyTP == null) {
                    // A cell that exactly one property writes (see getFamilyColumnFieldNameMap): it goes to that property.
                    if (familySoleWriterTPMap == null) {
                        familySoleWriterTPMap = getFamilyColumnFieldNameMap(type.javaType())._3;
                    }

                    final Map<String, Tuple2<String, Boolean>> soleWriterTPMap = familySoleWriterTPMap.get(family);

                    familyTP = soleWriterTPMap == null ? null : soleWriterTPMap.get(qualifier);

                    if (familyTP == CONTESTED_CELL_TP) {
                        isContestedCell = true;
                        familyTP = null;
                    } else if (familyTP != null && rowKeySetMethod != null && rowKeySetMethod.equals(entityInfo.getPropInfo(familyTP._1).setMethod)) {
                        // WHY: getCellWriterMap lists the row-key property like any other, but AnyPut.create never writes it (and
                        // the row key ignores mapped cells below), so a cell listed only for the row key is written by no property:
                        // route it as such instead of dropping it. (getFamilyColumnFieldNameMap already leaves out the row key it
                        // knows; this covers a map built concurrently with the row key's registration.)
                        familyTP = null;
                    }
                }

                if (familyTP == null) {
                    familyTP = familyTPMap.get(EMPTY_QUALIFIER);

                    // The family map keeps a single EMPTY_QUALIFIER entry: a real owner takes precedence over
                    // nested-bean fallbacks, and the first fallback is retained when no real owner exists.
                    // When that entry doesn't own this qualifier, resolve it against each candidate bean property
                    // of the family so cells of the other nested beans are not dropped or misrouted.
                    if (familyTP != null) {
                        final PropInfo fallbackPropInfo = entityInfo.getPropInfo(familyTP._1);
                        final boolean isBeanFallback = fallbackPropInfo != null && fallbackPropInfo.jsonXmlType.isBean();

                        // This branch is only reached with a non-empty, unknown qualifier (the empty qualifier
                        // resolves directly above). The fallback entry exists for bean-typed properties, whose
                        // nested field names are the qualifiers; routing a foreign qualifier into a scalar or
                        // versioned property would overwrite its real (empty-qualifier) cell value, so never use a
                        // non-bean fallback. The fallback may also be held by a scalar property sharing this family,
                        // so search the family's nested-bean properties for the owner of the qualifier.
                        // WHY: in a contested cell (several properties write it, possibly under different naming policies)
                        // the stored value belongs to whichever property was written to it, which depends on the policy and
                        // the write order, not on the qualifier; any rule that moved such a cell to another property traded one
                        // correct read for another. So a contested cell keeps exactly the routing it always had (the bean
                        // fallback when it knows the qualifier, else the first bean found in the family map's iteration order).
                        // Only a cell that no property writes uses the deterministic search (findNestedBeanOwner).
                        if (isContestedCell) {
                            if (!isBeanFallback || !getFamilyColumnFieldNameMap(fallbackPropInfo.jsonXmlType.javaType())._2.containsKey(qualifier)) {
                                final Tuple2<String, Boolean> fallbackTP = familyTP;

                                if (!isBeanFallback) {
                                    familyTP = null;
                                }

                                for (final Tuple2<String, Boolean> candidateTP : familyTPMap.values()) {
                                    final PropInfo candidatePropInfo = candidateTP == fallbackTP || candidateTP._2 ? null
                                            : entityInfo.getPropInfo(candidateTP._1);

                                    if (candidatePropInfo != null && candidatePropInfo.jsonXmlType.isBean()
                                            && getFamilyColumnFieldNameMap(candidatePropInfo.jsonXmlType.javaType())._2.containsKey(qualifier)) {
                                        familyTP = candidateTP;
                                        break;
                                    }
                                }
                            }
                        } else {
                            if (familyNestedBeanTPs == null) {
                                familyNestedBeanTPs = new HashMap<>();
                            }

                            List<Tuple2<String, Boolean>> nestedBeanTPs = familyNestedBeanTPs.get(family);

                            if (nestedBeanTPs == null) {
                                nestedBeanTPs = getNestedBeanTPs(entityInfo, familyTPMap);
                                familyNestedBeanTPs.put(family, nestedBeanTPs);
                            }

                            final Tuple2<String, Boolean> ownerTP = findNestedBeanOwner(entityInfo, nestedBeanTPs, qualifier);

                            if (ownerTP != null) {
                                familyTP = ownerTP;
                            } else if (!isBeanFallback) {
                                familyTP = null;
                            }
                        }
                    }
                }

                // ignore the unknown column:
                if (familyTP == null) {
                    continue;
                }

                fieldName = familyTP._1;
                familyPropInfo = entityInfo.getPropInfo(fieldName);

                // ignore the unknown field/property, and a read-only one (see isReadOnlyProperty), except a field-backed
                // read-only nested bean: its cells are written into the instance its field holds (getHeldNestedBean), which
                // never needs the setter, as before abacus-common 8.2 made such a property read-only. A field-backed property
                // is read-only only under @AccessFieldByMethod without a setter. Without the annotation the property is not
                // read-only; it is read through its field and filled in place as well.
                if (familyPropInfo == null
                        || (isReadOnlyProperty(familyPropInfo) && !(familyPropInfo.field != null && familyPropInfo.jsonXmlType.isBean() && !familyTP._2))) {
                    continue;
                }

                // The row key decoded from the cell's row is authoritative; a mapped cell must not change the entity's identity.
                if (rowKeySetMethod != null && rowKeySetMethod.equals(familyPropInfo.setMethod)) {
                    continue;
                }

                if (familyPropInfo.jsonXmlType.isBean() && !familyTP._2) {
                    // EMPTY_QUALIFIER is a family-level fallback, not a nested-property name.
                    // Flattened nested properties are written with their own qualifiers.
                    if (qualifier.isEmpty()) {
                        continue;
                    }

                    if (familyPropInfo != prevNestedFamilyPropInfo) {
                        prevNestedFamilyPropInfo = familyPropInfo;
                        propEntityClass = familyPropInfo.jsonXmlType.javaType();
                        propEntityColumnFieldNameMap = getFamilyColumnFieldNameMap(propEntityClass)._2;
                        propBeanInfo = getNestedBeanInfo(familyPropInfo, propEntityClass);
                    }
                    columnPropInfo = propBeanInfo.getPropInfo(propEntityColumnFieldNameMap.getOrDefault(qualifier, qualifier));

                    // ignore the unknown property, and a read-only one.
                    if (columnPropInfo == null || isReadOnlyProperty(columnPropInfo)) {
                        continue;
                    }

                    // WHY: a nested bean created for this row is assigned to its property once, after the last cell (below), not
                    // on creation: a setter or builder method that copies or normalizes its argument kept a snapshot of the still
                    // empty bean, and the cells written into the created instance were lost (all of them for a builder). Later
                    // cells of the property therefore find it in nestedBeanResults, never by reading the property back. Only a
                    // mutable entity's property is read (an immutable entity's intermediate result may be a builder, which the
                    // property cannot read: ClassCastException), for a mutable nested bean it already holds, which is filled in
                    // place. AnyPut.create also flattens an immutable nested bean (a record, or a bean built through its
                    // constructor or builder), which has no no-args constructor and no setters: its cells fill its intermediate
                    // result (createBeanResult).
                    Object propEntity = findNestedBeanResult(nestedBeanResults, familyPropInfo);

                    if (propEntity == null && !entityInfo.isImmutable && !propBeanInfo.isImmutable) {
                        propEntity = getHeldNestedBean(familyPropInfo, entity);

                        if (propEntity != null) {
                            // WHY: the held instance is recorded too (with no BeanInfo: there is nothing to finish), so the later
                            // cells of the property fill this same instance. A getter (read when there is no field, or under
                            // @AccessFieldByMethod) that returns a copy, or builds a new view on each call (a nested property
                            // computed from other fields), handed every cell a new instance that was then dropped: every cell
                            // of the property was lost, also for a row AnyPut.create wrote. It is assigned back after the last
                            // cell only when the property no longer returns it (see below).
                            if (nestedBeanResults == null) {
                                nestedBeanResults = new ArrayList<>(4);
                            }

                            nestedBeanResults.add(Tuple.of(familyPropInfo, null, propEntity));
                        }
                    }

                    if (propEntity == null) {
                        if (isReadOnlyProperty(familyPropInfo)) {
                            // no instance to fill (an immutable nested bean cannot be filled in place), and the read-only property
                            // cannot be assigned one
                            continue;
                        }

                        if (propBeanInfo.isImmutable) {
                            propEntity = propBeanInfo.createBeanResult();

                            // Only a mutable entity's property can be read (see above): the nested value an immutable entity's
                            // builder or constructor starts with is not consulted.
                            final Object existingPropEntity = entityInfo.isImmutable ? null : familyPropInfo.getPropValue(entity);

                            if (existingPropEntity != null) {
                                // A nested property without a cell keeps the value of the instance the property already holds,
                                // as it does when a mutable nested bean is filled in place.
                                for (final PropInfo nestedPropInfo : propBeanInfo.propInfoList) {
                                    nestedPropInfo.setPropValue(propEntity, nestedPropInfo.getPropValue(existingPropEntity));
                                }
                            }
                        } else {
                            propEntity = N.newInstance(propEntityClass);
                        }

                        if (nestedBeanResults == null) {
                            nestedBeanResults = new ArrayList<>(4);
                        }

                        nestedBeanResults.add(Tuple.of(familyPropInfo, propBeanInfo, propEntity));
                    }

                    if (columnPropInfo.jsonXmlType.isMap() && columnPropInfo.jsonXmlType.parameterTypes().get(1).javaType().equals(HBaseColumn.class)) {
                        columnValueType = columnPropInfo.jsonXmlType.parameterTypes().get(1).elementType();

                        if (familyColumnValueTypeMap == null) {
                            familyColumnValueTypeMap = new HashMap<>();
                        } else {
                            columnValueTypeMap = familyColumnValueTypeMap.get(family);
                        }

                        if (columnValueTypeMap == null) {
                            columnValueTypeMap = new HashMap<>();
                            familyColumnValueTypeMap.put(family, columnValueTypeMap);
                        }

                        columnValueTypeMap.put(qualifier, columnValueType);
                        columnMap = newVersionedMapTarget(columnPropInfo);
                        versionedContainers = deferVersionedContainer(versionedContainers, propEntity, columnPropInfo, columnMap.map);

                        if (columnMapMap == null) {
                            if (familyColumnMapMap == null) {
                                familyColumnMapMap = new HashMap<>();
                            }

                            columnMapMap = new HashMap<>();
                            familyColumnMapMap.put(family, columnMapMap);
                        }

                        columnMapMap.put(qualifier, columnMap);

                        legacyType = legacyVersionedType(propBeanInfo, propEntityClass, columnPropInfo);
                        familyLegacyTypeMap = putLegacyType(familyLegacyTypeMap, family, qualifier, legacyType);
                        putVersions(decodeVersionedCell(cell, columnValueType, legacyType), columnMap);
                    } else if (columnPropInfo.jsonXmlType.isCollection()
                            && columnPropInfo.jsonXmlType.parameterTypes().get(0).javaType().equals(HBaseColumn.class)) {
                        columnValueType = columnPropInfo.jsonXmlType.parameterTypes().get(0).elementType();

                        if (familyColumnValueTypeMap == null) {
                            familyColumnValueTypeMap = new HashMap<>();
                        } else {
                            columnValueTypeMap = familyColumnValueTypeMap.get(family);
                        }

                        if (columnValueTypeMap == null) {
                            columnValueTypeMap = new HashMap<>();
                            familyColumnValueTypeMap.put(family, columnValueTypeMap);
                        }

                        columnValueTypeMap.put(qualifier, columnValueType);
                        columnColl = newVersionedCollection((Class) columnPropInfo.jsonXmlType.javaType());
                        versionedContainers = deferVersionedContainer(versionedContainers, propEntity, columnPropInfo, columnColl);

                        if (columnCollectionMap == null) {
                            if (familyColumnCollectionMap == null) {
                                familyColumnCollectionMap = new HashMap<>();
                            }

                            columnCollectionMap = new HashMap<>();
                            familyColumnCollectionMap.put(family, columnCollectionMap);
                        }

                        columnCollectionMap.put(qualifier, columnColl);

                        legacyType = legacyVersionedType(propBeanInfo, propEntityClass, columnPropInfo);
                        familyLegacyTypeMap = putLegacyType(familyLegacyTypeMap, family, qualifier, legacyType);
                        addVersions(decodeVersionedCell(cell, columnValueType, legacyType), columnColl);
                    } else if (columnPropInfo.jsonXmlType.javaType().equals(HBaseColumn.class)) {
                        if (assignedSingleVersionColumns == null) {
                            assignedSingleVersionColumns = new HashMap<>();
                        }

                        if (!assignedSingleVersionColumns.computeIfAbsent(family, k -> new HashSet<>()).add(qualifier)) {
                            continue;
                        }

                        columnValueType = columnPropInfo.jsonXmlType.parameterTypes().get(0);
                        column = (HBaseColumn<?>) decodeVersionedCell(cell, columnValueType,
                                legacyVersionedType(propBeanInfo, propEntityClass, columnPropInfo));

                        columnPropInfo.setPropValue(propEntity, column);
                    } else {
                        if (assignedSingleVersionColumns == null) {
                            assignedSingleVersionColumns = new HashMap<>();
                        }

                        if (!assignedSingleVersionColumns.computeIfAbsent(family, k -> new HashSet<>()).add(qualifier)) {
                            continue;
                        }

                        columnPropInfo.setPropValue(propEntity, getCellValue(cell, columnPropInfo.jsonXmlType));
                    }

                } else if (familyPropInfo.jsonXmlType.isMap() && familyPropInfo.jsonXmlType.parameterTypes().get(1).javaType().equals(HBaseColumn.class)) {
                    columnValueType = familyPropInfo.jsonXmlType.parameterTypes().get(1).elementType();

                    if (familyColumnValueTypeMap == null) {
                        familyColumnValueTypeMap = new HashMap<>();
                    } else {
                        columnValueTypeMap = familyColumnValueTypeMap.get(family);
                    }

                    if (columnValueTypeMap == null) {
                        columnValueTypeMap = new HashMap<>();
                        familyColumnValueTypeMap.put(family, columnValueTypeMap);
                    }

                    columnValueTypeMap.put(qualifier, columnValueType);
                    columnMap = newVersionedMapTarget(familyPropInfo);
                    versionedContainers = deferVersionedContainer(versionedContainers, entity, familyPropInfo, columnMap.map);

                    if (columnMapMap == null) {
                        if (familyColumnMapMap == null) {
                            familyColumnMapMap = new HashMap<>();
                        }

                        columnMapMap = new HashMap<>();
                        familyColumnMapMap.put(family, columnMapMap);
                    }

                    columnMapMap.put(qualifier, columnMap);

                    columnMap.put(HBaseColumn.valueOf(getCellValue(cell, columnValueType), cell.getTimestamp()));
                } else if (familyPropInfo.jsonXmlType.isCollection()
                        && familyPropInfo.jsonXmlType.parameterTypes().get(0).javaType().equals(HBaseColumn.class)) {
                    columnValueType = familyPropInfo.jsonXmlType.parameterTypes().get(0).elementType();

                    if (familyColumnValueTypeMap == null) {
                        familyColumnValueTypeMap = new HashMap<>();
                    } else {
                        columnValueTypeMap = familyColumnValueTypeMap.get(family);
                    }

                    if (columnValueTypeMap == null) {
                        columnValueTypeMap = new HashMap<>();
                        familyColumnValueTypeMap.put(family, columnValueTypeMap);
                    }

                    columnValueTypeMap.put(qualifier, columnValueType);
                    columnColl = newVersionedCollection((Class) familyPropInfo.jsonXmlType.javaType());
                    versionedContainers = deferVersionedContainer(versionedContainers, entity, familyPropInfo, columnColl);

                    if (columnCollectionMap == null) {
                        if (familyColumnCollectionMap == null) {
                            familyColumnCollectionMap = new HashMap<>();
                        }

                        columnCollectionMap = new HashMap<>();
                        familyColumnCollectionMap.put(family, columnCollectionMap);
                    }

                    columnCollectionMap.put(qualifier, columnColl);

                    column = HBaseColumn.valueOf(getCellValue(cell, columnValueType), cell.getTimestamp());
                    columnColl.add(column);
                } else if (familyPropInfo.jsonXmlType.javaType().equals(HBaseColumn.class)) {
                    if (assignedSingleVersionColumns == null) {
                        assignedSingleVersionColumns = new HashMap<>();
                    }

                    if (!assignedSingleVersionColumns.computeIfAbsent(family, k -> new HashSet<>()).add(qualifier)) {
                        continue;
                    }

                    columnValueType = familyPropInfo.jsonXmlType.parameterTypes().get(0);
                    column = HBaseColumn.valueOf(getCellValue(cell, columnValueType), cell.getTimestamp());

                    familyPropInfo.setPropValue(entity, column);
                } else {
                    if (assignedSingleVersionColumns == null) {
                        assignedSingleVersionColumns = new HashMap<>();
                    }

                    if (!assignedSingleVersionColumns.computeIfAbsent(family, k -> new HashSet<>()).add(qualifier)) {
                        continue;
                    }

                    familyPropInfo.setPropValue(entity, getCellValue(cell, familyPropInfo.jsonXmlType));
                }
            }

            if (versionedContainers != null) {
                // WHY: a versioned Collection/Map property receives its later versions (cells) after its container is created,
                // but setPropValue stores a CONVERTED copy when the container is not an instance of the declared type (an
                // ImmutableList/ImmutableSet/ImmutableMap property gets the ArrayList/HashSet/HashMap N.newCollection/newMap
                // build, also as a component of an immutable nested bean): the copy was taken while still empty, so every
                // version was lost. Each container is therefore assigned once, after the last cell, in creation order (a
                // later container for the same property still replaces an earlier one, as before), and before the nested beans
                // holding some of them are built or handed to a setter that may copy them below.
                for (final Tuple3<Object, PropInfo, Object> versionedContainer : versionedContainers) {
                    final Object container = versionedContainer._3 instanceof final BufferedVersionedList buffered ? buffered.finish() : versionedContainer._3;
                    versionedContainer._2.setPropValue(versionedContainer._1, container);
                }
            }

            if (nestedBeanResults != null) {
                // Assign each nested bean created for this row, now complete (see above), in creation order; an immutable one is
                // first built from the intermediate result its cells filled (finishBeanResult returns a mutable one as is).
                for (int i = 0, size = nestedBeanResults.size(); i < size; i++) {
                    final Tuple3<PropInfo, BeanInfo, Object> nestedBeanResult = nestedBeanResults.get(i);

                    if (nestedBeanResult._2 == null) {
                        // An instance the property already held, filled in place: when the property still returns it (its field,
                        // or a plain getter where the getter is read: no field, or @AccessFieldByMethod), nothing is assigned, as
                        // before; a getter that returns another instance (a copy or a new view) gets the filled one through the
                        // setter, unless the property is read-only.
                        if (!isReadOnlyProperty(nestedBeanResult._1) && nestedBeanResult._1.getPropValue(entity) != nestedBeanResult._3) {
                            nestedBeanResult._1.setPropValue(entity, nestedBeanResult._3);
                        }
                    } else {
                        nestedBeanResult._1.setPropValue(entity, nestedBeanResult._2.finishBeanResult(nestedBeanResult._3));
                    }
                }
            }

            return entityInfo.finishBeanResult(entity);
        } else {
            final CellScanner cellScanner = result.cellScanner();

            if (!cellScanner.advance()) {
                return type.defaultValue();
            }

            final Cell cell = cellScanner.current();

            final T value = (T) getCellValue(cell, type);

            if (cellScanner.advance()) {
                final Cell extraCell = cellScanner.current();
                throw new IllegalArgumentException(
                        "Cannot convert a result with more than one cell to class: " + ClassUtil.getCanonicalClassName(type.javaType())
                                + ". Found unexpected extra column: " + getFamilyString(extraCell) + ":" + getQualifierString(extraCell));
            }

            return value;
        }
    }

    /**
     * Creates a mapper whose validation and conversion failures are raised when it is applied to a result.
     *
     * @param targetType the class to convert each result to
     * @param <T> the target type
     * @return the deferred result converter
     */
    private static <T> Function<Result, T> createRowMapper(final Class<T> targetType) {
        // Lazily resolve and cache bean/column metadata on the first row rather than re-resolving on every row of a scan.
        // WHY one volatile reference to an immutable holder (not plain mutable fields): defensive, so the mapper stays safe even if
        // apply is ever called concurrently. Through the Stream returned by scan(..., Class) it is not today: even under
        // .parallel(), abacus-common 8.3.x calls the upstream map from the workers one at a time under the stream's lock, which
        // orders the calls (happens-before). With separate non-volatile fields set one by one, a concurrent caller could see the
        // "initialized" flag set while the bean metadata it guards was still null in its view. The holder's fields are final and it
        // is published through a single volatile write, so a thread sees either no metadata (and resolves it itself; the race is
        // benign, every thread resolves the same immutable values from the shared caches) or all of it.
        return new Function<>() {
            private volatile RowMapperMeta<T> meta;

            @Override
            public T apply(final Result result) {
                N.checkArgNotNull(result, cs.result);

                RowMapperMeta<T> m = meta;

                if (m == null) {
                    m = resolveRowMapperMeta(targetType);
                    meta = m;
                }

                if (result.isEmpty()) {
                    return m.type.defaultValue();
                }

                try {
                    return toValue(m.type, m.entityInfo, m.rowKeySetMethod, m.rowKeyType, m.familyFieldNameMap, m.familySoleWriterTPMap, result);
                } catch (final IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        };
    }

    // The per-target-type metadata createRowMapper resolves once; the bean fields are null for a non-bean target type.
    private record RowMapperMeta<T>(Type<T> type, BeanInfo entityInfo, Method rowKeySetMethod, Type<?> rowKeyType,
            Map<String, Map<String, Tuple2<String, Boolean>>> familyFieldNameMap, Map<String, Map<String, Tuple2<String, Boolean>>> familySoleWriterTPMap) {
    }

    private static <T> RowMapperMeta<T> resolveRowMapperMeta(final Class<T> targetType) throws IllegalArgumentException {
        N.checkArgNotNull(targetType, cs.targetType);

        final Type<T> type = N.typeOf(targetType);

        // The isAssignableFrom clause (here and in the other conversions) is defensive: abacus-common 8.3.x types every Map
        // class as a Map type (isMap() true, isBean() false), an @Entity-annotated Map subclass included, so type.isMap()
        // already rejects it. It keeps a Map class rejected should a later abacus-common type such a class as a bean.
        if (type.isMap() || Map.class.isAssignableFrom(targetType)) {
            throw new IllegalArgumentException("Map type is not supported for HBase result conversion");
        }

        if (!type.isBean()) {
            return new RowMapperMeta<>(type, null, null, null, null, null);
        }

        final BeanInfo entityInfo = ParserUtil.getBeanInfo(targetType);
        final Method rowKeySetMethod = getRowKeySetMethod(targetType);
        final Type<?> rowKeyType = getRowKeyType(entityInfo, rowKeySetMethod);
        final var familyMaps = getFamilyColumnFieldNameMap(targetType);

        return new RowMapperMeta<>(type, entityInfo, rowKeySetMethod, rowKeyType, familyMaps._1, familyMaps._3);
    }

    // Guard here rather than in each scan(..., Class) overload: the returned Stream is lazy, so an
    // unchecked targetType would only fail when the first row is pulled, far from the call site.
    /**
     * Adds lazy conversion to a newly created result stream after validating the requested type.
     *
     * @param results the newly created result stream
     * @param targetType the class to convert each result to
     * @param <T> the target type
     * @return the lazily mapped stream
     * @throws IllegalArgumentException if {@code targetType} is {@code null}
     */
    private static <T> Stream<T> mapResults(final Stream<Result> results, final Class<T> targetType) throws IllegalArgumentException {
        N.checkArgNotNull(targetType, cs.targetType);

        return results.filter(result -> !result.isEmpty()).map(createRowMapper(targetType));
    }

    // The type the row key of entityInfo's rows is decoded as, or null without a row-key property.
    // WHY not simply the setter's parameter type: for a row-key property declared with a type variable of a generic superclass
    // (Entity extends Base<Long>, Base<K> declaring "K id") that is the erasure (Object), so the row key was stored as a String
    // into a property the entity binds to Long (heap pollution: ClassCastException where it is read). The property's type,
    // resolved against the entity class, is used where it narrows the parameter type, as PropInfo.setPropValue does for the
    // entity's other generic properties. So is the property's (parameterized) type of a value-wrapper row key (Optional,
    // u.Optional, u.Nullable, Holder, also nested): the setter's raw parameter type decoded an Optional<Long> key as an
    // Optional<String> (heap pollution: ClassCastException where the key is read), and an Optional<byte[]> one, which
    // toRowKeyBytes writes as the held raw bytes, as an Optional<String> of their text (it now holds the row's raw bytes, never
    // decoded from the legacy "[1, -2]" text form; see getRowKeyValue). Any other row key is decoded as before.
    private static Type<?> getRowKeyType(final BeanInfo entityInfo, final Method rowKeySetMethod) {
        if (rowKeySetMethod == null) {
            return null;
        }

        final Class<?> parameterType = rowKeySetMethod.getParameterTypes()[0];
        final PropInfo rowKeyPropInfo = entityInfo.getPropInfo(Beans.getPropNameByMethod(rowKeySetMethod));

        if (rowKeyPropInfo != null && rowKeyPropInfo.clazz == parameterType && isValueWrapperClass(parameterType)) {
            return rowKeyPropInfo.type;
        }

        return rowKeyPropInfo != null && rowKeyPropInfo.clazz != parameterType && parameterType.isAssignableFrom(rowKeyPropInfo.clazz) ? rowKeyPropInfo.type
                : N.typeOf(parameterType);
    }

    // ByteBuffer is special-cased to mirror the write side (toRawBytes stores a ByteBuffer's raw remaining
    // bytes): reading it back through Type.valueOf(String) would base64-decode the UTF-8 string of those raw
    // bytes and silently corrupt the value. The same holds for a value wrapper of byte[] / ByteBuffer (Optional<byte[]>,
    // Holder<ByteBuffer>, nested ones...), which is also stored as the held value's raw bytes (a wrapped byte[] cell escaped
    // where needed: see escapeLegacyByteArrayText).
    // WHY a row key gets no legacy-text decoding (unlike a cell, see toBinaryValue): the row read here is the one the entity is
    // written back to (AnyPut.create(entity), mapper put/delete re-derive it from the key through toRowKeyBytes, which writes
    // the held raw bytes). Decoding row "[1, -2]" as {1, -2} made that write target row \x01\xFE, a different row: an update
    // created a second row and a delete deleted nothing. So the key holds the row's raw bytes and re-derives the same row;
    // a row written under an earlier version as the text "[1, -2]" reads back as the seven bytes of that text, which still
    // address it (earlier versions decoded such a key as an Optional<String> of the row's text, heap pollution failing with
    // ClassCastException where the key was read, so there is no read behaviour to keep).
    private static Object getRowKeyValue(final Cell cell, final Type<?> targetType) {
        if (isBinaryType(targetType)) {
            return toBinaryValue(targetType, copyOf(cell.getRowArray(), cell.getRowOffset(), cell.getRowLength()), false);
        } else {
            return targetType.valueOf(getRowKeyString(cell));
        }
    }

    private static Object getCellValue(final Cell cell, final Type<?> targetType) {
        if (isBinaryType(targetType)) {
            return toBinaryValue(targetType, copyOf(cell.getValueArray(), cell.getValueOffset(), cell.getValueLength()), true);
        } else {
            return targetType.valueOf(getValueString(cell));
        }
    }

    // Whether `type` is byte[], ByteBuffer, or a java.util.Optional, u.Optional, u.Nullable or Holder (also nested) of one:
    // the types whose value is stored as raw bytes rather than as text (a wrapped byte[] escaped where its bytes are themselves
    // legacy text or empty: see escapeLegacyByteArrayText).
    private static boolean isBinaryType(final Type<?> type) {
        final Class<?> cls = type.javaType();

        if (byte[].class.equals(cls) || ByteBuffer.class.equals(cls)) {
            return true;
        } else if (isValueWrapperClass(cls)) {
            final List<Type<?>> parameterTypes = type.parameterTypes();

            return N.notEmpty(parameterTypes) && isBinaryType(parameterTypes.get(0));
        }

        return false;
    }

    // Whether `type` is a value wrapper (any nesting) of byte[]: the types whose cells are read with legacy-text decoding (see
    // toBinaryValue) and therefore written escaped (see toValueBytes(Object, Type)). A wrapper of ByteBuffer is not one.
    private static boolean isWrappedByteArrayType(final Type<?> type) {
        if (type == null || !isValueWrapperClass(type.javaType())) {
            return false;
        }

        Type<?> leafType = type;

        while (isValueWrapperClass(leafType.javaType())) {
            final List<Type<?>> parameterTypes = leafType.parameterTypes();

            if (N.isEmpty(parameterTypes)) {
                return false;
            }

            leafType = parameterTypes.get(0);
        }

        return byte[].class.equals(leafType.javaType());
    }

    private static boolean isValueWrapperClass(final Class<?> cls) {
        return java.util.Optional.class.equals(cls) || u.Optional.class.equals(cls) || u.Nullable.class.equals(cls) || Holder.class.equals(cls);
    }

    // Builds the value of the binary `type` (see isBinaryType) from a cell's (or row's) bytes, wrapping it in each wrapper level.
    // With decodeLegacyText (cell values, not row keys: see getRowKeyValue), a wrapper of byte[] (not of ByteBuffer) also reads
    // the cells earlier versions wrote for it, which stored the wrapped array as its N.stringOf text ("[1, -2]"), so that
    // existing data reads back unchanged:
    // - a cell that is exactly such text (see parseLegacyByteArrayText) is decoded as that text, ONCE: the decoded array is the
    //   value, even if it is itself such text. The write side relies on that: it stores an array that is itself such text, and
    //   an empty array, in the text form of its bytes (see escapeLegacyByteArrayText), so this decoding returns the original
    //   array and every array this version writes round-trips, as every legacy cell does.
    // With or without decodeLegacyText, for a wrapper of byte[]:
    // - an EMPTY cell is, as before, an empty innermost wrapper (Optional.of(Optional.empty()) reads back as itself, a Holder
    //   version written with a null value as Holder.of(null)), not a present empty array.
    // A wrapper of ByteBuffer has neither rule: its cell is the buffer's bytes whatever they are, so an EMPTY cell reads as a
    // PRESENT empty buffer (an empty cell of an Optional<Optional<ByteBuffer>> property reads as Optional.of(Optional.of(empty
    // buffer)), as it did when the cell was decoded as text; so the entity writer skips Optional.of(Optional.empty()) of such
    // a property instead of writing that cell: see isSkippedValue).
    private static Object toBinaryValue(final Type<?> type, final byte[] bytes, final boolean decodeLegacyText) {
        final Class<?> cls = type.javaType();

        if (byte[].class.equals(cls)) {
            return bytes;
        } else if (ByteBuffer.class.equals(cls)) {
            return ByteBuffer.wrap(bytes);
        }

        Type<?> leafType = type;

        while (isValueWrapperClass(leafType.javaType())) {
            leafType = leafType.parameterTypes().get(0);
        }

        final Object leafValue;

        if (ByteBuffer.class.equals(leafType.javaType())) {
            leafValue = ByteBuffer.wrap(bytes);
        } else if (bytes.length == 0) {
            leafValue = null;
        } else {
            final byte[] legacy = decodeLegacyText ? parseLegacyByteArrayText(bytes) : null;
            leafValue = legacy == null ? bytes : legacy;
        }

        return wrapBinaryValue(type, leafValue);
    }

    // Wraps leafValue in each wrapper level of `type`; a null leaf makes the innermost wrapper empty (as Type.valueOf("") does).
    private static Object wrapBinaryValue(final Type<?> type, final Object leafValue) {
        final Class<?> cls = type.javaType();

        if (!isValueWrapperClass(cls)) {
            return leafValue;
        }

        final Object element = wrapBinaryValue(type.parameterTypes().get(0), leafValue);

        if (java.util.Optional.class.equals(cls)) {
            return java.util.Optional.ofNullable(element);
        } else if (u.Optional.class.equals(cls)) {
            return u.Optional.ofNullable(element);
        } else if (u.Nullable.class.equals(cls)) {
            return u.Nullable.of(element);
        } else {
            return Holder.of(element);
        }
    }

    /**
     * Decodes {@code bytes} as the {@code N.stringOf} text of a {@code byte[]} ({@code "[]"}, {@code "[1, -2, 127]"}), the form
     * earlier versions stored a value-wrapped {@code byte[]} in, or returns {@code null} if it is not exactly that canonical
     * text: {@code '['}, then numbers in {@code -128..127} separated by exactly {@code ", "}, then {@code ']'}, each number
     * written as {@code Byte.toString} writes it (no {@code '+'}, no leading zeros, no {@code "-0"}). So {@code "[007]"},
     * {@code "[-0]"}, {@code "[1,2]"}, {@code "[1,  2]"} and {@code "[999]"} are not decoded.
     *
     * @param bytes the cell bytes
     * @return the decoded array, or {@code null} if {@code bytes} is not the text form of a {@code byte[]}
     */
    // WHY a hand-written scanner, not a regex: java.util.regex recurses once per repetition of a capturing group, so a pattern
    // for this text threw StackOverflowError on a legacy cell of a few thousand elements. This scan is linear, does not
    // recurse, and checks the canonical form directly, so the decoded array always renders back to exactly these bytes.
    static byte[] parseLegacyByteArrayText(final byte[] bytes) {
        // WHY two scans: the output was allocated (a third of the input) before the first element was looked at, so deciding that
        // a large binary value which merely starts with '[' and ends with ']' is NOT such text (every write of a wrapped byte[]
        // asks, see escapeLegacyByteArrayText) allocated megabytes to throw away. The first scan validates and counts without
        // allocating; only text that is canonical, which is rare and small, is scanned again into an array of its exact size.
        final int count = scanLegacyByteArrayText(bytes, 0, bytes.length, null);

        if (count < 0) {
            return null;
        }

        final byte[] result = new byte[count];

        if (count > 0) {
            scanLegacyByteArrayText(bytes, 0, bytes.length, result);
        }

        return result;
    }

    /** Tells whether {@code bytes} is exactly canonical legacy text (see {@link #parseLegacyByteArrayText(byte[])}); allocates nothing. */
    static boolean isLegacyByteArrayText(final byte[] bytes) {
        return scanLegacyByteArrayText(bytes, 0, bytes.length, null) >= 0;
    }

    // Scans bytes[from, to) as canonical legacy text: returns the number of elements, or -1 if it is not such text; stores the
    // elements into out when out is not null (it must hold that many).
    private static int scanLegacyByteArrayText(final byte[] bytes, final int from, final int to, final byte[] out) {
        final int len = to - from;

        if (len < 2 || bytes[from] != '[' || bytes[to - 1] != ']') {
            return -1;
        } else if (len == 2) {
            return 0;
        }

        final int end = to - 1; // index of the closing ']'
        int count = 0;
        int i = from + 1;

        while (true) {
            final boolean negative = bytes[i] == '-';

            if (negative) {
                i++;
            }

            final int digitsStart = i;
            int value = 0;

            while (i < end && i - digitsStart < 3 && bytes[i] >= '0' && bytes[i] <= '9') {
                value = value * 10 + (bytes[i] - '0');
                i++;
            }

            final int digits = i - digitsStart;

            if (digits == 0 || (digits > 1 && bytes[digitsStart] == '0') || (negative && value == 0)) {
                return -1;
            }

            value = negative ? -value : value;

            if (value < Byte.MIN_VALUE || value > Byte.MAX_VALUE) {
                return -1;
            }

            if (out != null) {
                out[count] = (byte) value;
            }

            count++;

            if (i == end) {
                return count;
            } else if (bytes[i] != ',' || i + 2 >= end || bytes[i + 1] != ' ') {
                return -1;
            }

            i += 2;
        }
    }

    // The whole type of the versioned property columnPropInfo of a nested bean read with the parameterized BeanInfo propBeanInfo
    // (see getNestedBeanInfo) when the class's BeanInfo types it as no versioned type (a type variable: the T value of Box<T> for
    // a Box<Map<Long, HBaseColumn<Integer>>> property), or null. Earlier versions wrote nested beans with the class's BeanInfo, so
    // they stored such a property's HBaseColumn value(s) as ONE text cell ("5:7", or a JSON list or map of them) at the put's
    // timestamp, which the parameterized BeanInfo then decoded as a single value of the column's value type (NumberFormatException).
    private static Type<?> legacyVersionedType(final BeanInfo propBeanInfo, final Class<?> propEntityClass, final PropInfo columnPropInfo) {
        final BeanInfo classBeanInfo = ParserUtil.getBeanInfo(propEntityClass);

        if (propBeanInfo == classBeanInfo) {
            return null;
        }

        final PropInfo classPropInfo = classBeanInfo.getPropInfo(columnPropInfo.name);

        return classPropInfo == null || isVersionedType(classPropInfo.jsonXmlType) ? null : columnPropInfo.jsonXmlType;
    }

    // The type whose legacy text the reader looks for in a cell of this versioned nested property before it decodes the cell as
    // one binary version (see decodeVersionedCell): legacyVersionedType when valueType, the property's HBaseColumn value type,
    // wraps byte[]; otherwise null. The write side (AnyPut.create) escapes by the same type (see toVersionedValueBytes).
    static Type<?> legacyVersionedTextType(final BeanInfo propBeanInfo, final Class<?> propEntityClass, final PropInfo columnPropInfo,
            final Type<?> valueType) {
        return isWrappedByteArrayType(valueType) ? legacyVersionedType(propBeanInfo, propEntityClass, columnPropInfo) : null;
    }

    private static boolean isVersionedType(final Type<?> type) {
        return type.javaType().equals(HBaseColumn.class) || (type.isMap() && type.parameterTypes().get(1).javaType().equals(HBaseColumn.class))
                || (type.isCollection() && type.parameterTypes().get(0).javaType().equals(HBaseColumn.class));
    }

    private static Map<String, Map<String, Type<?>>> putLegacyType(Map<String, Map<String, Type<?>>> familyLegacyTypeMap, final String family,
            final String qualifier, final Type<?> legacyType) {
        if (legacyType != null) {
            if (familyLegacyTypeMap == null) {
                familyLegacyTypeMap = new HashMap<>();
            }

            familyLegacyTypeMap.computeIfAbsent(family, k -> new HashMap<>()).put(qualifier, legacyType);
        }

        return familyLegacyTypeMap;
    }

    private static Type<?> findLegacyType(final Map<String, Map<String, Type<?>>> familyLegacyTypeMap, final String family, final String qualifier) {
        if (familyLegacyTypeMap == null) {
            return null;
        }

        final Map<String, Type<?>> legacyTypeMap = familyLegacyTypeMap.get(family);

        return legacyTypeMap == null ? null : legacyTypeMap.get(qualifier);
    }

    // Decodes a cell of a versioned property: an HBaseColumn of the cell's value at the cell's timestamp. A cell whose text is no
    // value of valueType is, when legacyType is given (see legacyVersionedType), decoded as the text cell an earlier version wrote:
    // the HBaseColumn, or the Collection of them, that its text holds, each at its own version. A text that is no such value
    // either fails with the original exception. A value type that accepts any text (String, Object) reads such a cell as its text.
    // WHY a value type wrapping byte[] asks for the legacy text FIRST: its binary decoding accepts every cell, so "the value
    // type rejects the text" never happened and the one text cell an earlier version wrote for, say, a
    // Box<List<HBaseColumn<Optional<byte[]>>>> property (["5:[1, 2]", "3:[3]"]) was read as a single version holding the
    // bytes of that text, stamped with the cell's timestamp. Only a cell that is EXACTLY such text is taken as one (see
    // parseLegacyVersionedText); the writer stores an array that is itself such text in the escaped form of its bytes (see
    // toVersionedValueBytes), which is canonical byte[] text and never this text, so every array this version writes still
    // reads back as itself.
    // A bare byte[] / ByteBuffer value type, and a wrapper of ByteBuffer, are NOT read that way: their cells have no escaped
    // form, so a legacy text cell cannot be told from the same bytes stored as a value, and such a cell reads as one version
    // holding the cell's bytes. For a bare byte[] / ByteBuffer it always did. For a wrapper of ByteBuffer this loses what such
    // a cell still held: earlier versions stored a wrapped ByteBuffer as no bytes, so the cell (["5:", "3:"]) holds the
    // version numbers without any value, and it now reads as ONE version, at the cell's timestamp, whose buffer holds the bytes
    // of that text (the versions 5 and 3 are gone and the value is made up). That is accepted: without an escaped form the
    // text cannot be told from a stored buffer holding the same bytes, and reading a buffer this version wrote back as
    // something else would be worse than misreading a cell whose values were already lost when it was written.
    private static Object decodeVersionedCell(final Cell cell, final Type<?> valueType, final Type<?> legacyType) {
        if (legacyType != null && isWrappedByteArrayType(valueType)) {
            final byte[] bytes = copyOf(cell.getValueArray(), cell.getValueOffset(), cell.getValueLength());
            final Object legacy = parseLegacyVersionedText(bytes, legacyType);

            if (legacy != null) {
                return legacy instanceof final Map<?, ?> map ? map.values() : legacy;
            }

            return HBaseColumn.valueOf(toBinaryValue(valueType, bytes, true), cell.getTimestamp());
        }

        try {
            return HBaseColumn.valueOf(getCellValue(cell, valueType), cell.getTimestamp());
        } catch (final RuntimeException e) {
            if (legacyType == null) {
                throw e;
            }

            final Object legacy;

            try {
                legacy = legacyType.valueOf(getValueString(cell));
            } catch (final RuntimeException legacyError) {
                e.addSuppressed(legacyError);
                throw e;
            }

            if (legacy == null) {
                throw e;
            }

            return legacy instanceof final Map<?, ?> map ? map.values() : legacy;
        }
    }

    /**
     * Decodes {@code bytes} as the one text cell earlier versions wrote for a versioned property of a generic nested bean
     * (see {@code legacyVersionedType}) whose value type wraps {@code byte[]}: the {@code N.stringOf} text of the property's
     * whole value ({@code "5:[1, 2]"} for an {@code HBaseColumn}, {@code ["5:[1, 2]", "3:[3]"]} for a collection of them,
     * {@code {"5": "5:[1, 2]"}} for a map, whose keys are the text of the map's declared key type, such as
     * {@code {"a": "5:[1, 2]"}} for {@code String} keys). Returns {@code null} unless {@code bytes} is exactly such text, in either
     * spelling earlier versions used for a version without a value (an empty value wrapper or a {@code null} value): the text
     * {@code null} ({@code "3:null"}, abacus-common up to 7.8.7) or the reserved marker abacus-common writes since
     * ({@code "3:\~abacus-hbase-column:v1~R"} for an empty wrapper, {@code ...~N} for a {@code null} value). A version
     * spelled {@code "3:null"} is decoded as an empty value wrapper, like the {@code ...~R} marker: the versions that wrote it
     * rendered an empty wrapper and a {@code null} value alike, so the two cannot be told apart. Canonical {@code byte[]}
     * text ({@code "[]"}, {@code "[1, 2]"}: see {@link #parseLegacyByteArrayText(byte[])}) is never such text; it is the
     * cell of one version.
     *
     * @param bytes the cell bytes
     * @param legacyType the whole type of the versioned property
     * @return the decoded {@code HBaseColumn}, {@code Collection} or {@code Map} of them, or {@code null} if {@code bytes} is
     *         not exactly the legacy text of a {@code legacyType} value
     */
    // WHY exact and not "whatever legacyType.valueOf accepts": the writer escapes exactly the arrays this method accepts (see
    // toVersionedValueBytes), and the parsers are lenient ("12:34" decodes as version 12 of {34}), so a lenient rule would
    // store many ordinary binary values as text.
    // WHY the text is validated by a scan before anything is allocated: every read and every write of such a property asks,
    // and a large binary value that merely starts with '[' and ends with ']' (or a large JSON document stored as bytes) would
    // otherwise be copied into a String and run through the JSON parser just to be rejected. The scan is linear, does not
    // recurse (no StackOverflowError on deeply nested input) and accepts only the few characters such text is made of (any
    // JSON string content only in a map key), so the String is built only for text that has the shape of legacy text, which
    // is rare and small.
    // WHY the rendering is compared as well: it settles what the scan leaves to the parser (a version beyond the range of a
    // long), and keeps "is exactly such text" tied to what abacus-common renders rather than to this scan alone.
    // WHY "3:null" is rewritten to the marker spelling before decoding: abacus-common now reads that text as the VALUE "null"
    // (a byte[] holding one zero byte) and renders a version without a value as the marker, so the cell an older version
    // wrote for [{1, 2}@5, Optional.empty()@3] would decode to a made-up value and never render back to itself.
    // WHY "[]" stays one version holding an empty array, although an earlier version also wrote an empty collection as "[]":
    // the two cannot be told apart, the empty collection carries no version to lose, and "[]" is what this version writes for
    // an empty array (earlier versions read it that way too).
    static Object parseLegacyVersionedText(final byte[] bytes, final Type<?> legacyType) {
        final boolean isContainer = legacyType.isMap() || legacyType.isCollection();

        if (!isLegacyVersionedText(bytes, legacyType.isMap(), isContainer)) {
            return null;
        }

        try {
            // UTF-8 (only a map key may hold other than ASCII), now in the one spelling abacus-common renders
            final String text = Bytes.toString(bytes);
            final String normalized = isContainer ? normalizeLegacyNullVersions(text)
                    : text.endsWith(LEGACY_NULL_VERSION) ? text.substring(0, text.length() - LEGACY_NULL_VERSION.length()) + EMPTY_VERSION : text;

            final Object decoded = orderedLegacyVersionedType(legacyType).valueOf(normalized);

            return decoded != null && normalized.equals(N.stringOf(decoded)) ? decoded : null;
        } catch (final RuntimeException e) {
            return null; // not a value of legacyType: an ordinary binary cell
        }
    }

    // Rewrites every "N:null" item of container text that passed isLegacyVersionedText (an item, a JSON string, ending in
    // ':null"') to the marker spelling, and leaves map keys as they are.
    // WHY not text.replace: a map KEY may end in ":null" as well ({"x:null": "5:[1, 2]"} for String keys), and it is no
    // version: rewritten, it would be decoded as another key, which a key type that does not take the marker text rejects
    // (and with it the whole cell). In such text ':null"' always ends a JSON string (the quote follows 'l', so no backslash
    // escapes it), and a key's closing quote is followed by ':', an item's by ", " or the closing bracket.
    private static String normalizeLegacyNullVersions(final String text) {
        int index = text.indexOf(LEGACY_NULL_VERSION_IN_JSON);

        if (index < 0) {
            return text;
        }

        final StringBuilder sb = new StringBuilder(text.length() + 32);
        int from = 0;

        do {
            final int after = index + LEGACY_NULL_VERSION_IN_JSON.length();

            if (after >= text.length() || text.charAt(after) != ':') {
                sb.append(text, from, index).append(EMPTY_VERSION_IN_JSON);
                from = after;
            }

            index = text.indexOf(LEGACY_NULL_VERSION_IN_JSON, after);
        } while (index >= 0);

        return sb.append(text, from, text.length()).toString();
    }

    // Whether bytes is, character for character, text that abacus-common renders (or rendered, see parseLegacyVersionedText)
    // for the whole value of a versioned property whose value type wraps byte[]:
    //   item       := version ':' ( canonical byte[] text | "null" | marker 'R' | marker 'N' )      5:[1, 2]   3:null
    //   HBaseColumn: item
    //   Collection : '[' element { ", " element } ']'        element := '"' item '"' | "null"       ["5:[1, 2]", "3:[3]"]
    //   Map        : '{' [ entry { ", " entry } ] '}'        entry   := '"' key "\": " element      {"5": "5:[1, 2]"}
    // with version the decimal text of a long, key the content of a JSON string (any bytes up to the first '"' that no
    // backslash escapes, see scanJsonStringContent) and, inside a JSON string, the marker's backslash doubled. "[]" is not
    // accepted: it is canonical byte[] text. Linear, without recursion or allocation. A key whose bytes are not valid UTF-8
    // passes too (the decoding turns them into U+FFFD, which renders back the same): harmless, as the keys are not used and the
    // writer escapes an array equal to such text by the same test, so it still round-trips.
    // WHY any key and not only a version: the key is the text of the map's declared key type, which is not always Long
    // ({"a": "5:[1, 2]"} for a Map<String, HBaseColumn<Optional<byte[]>>>, "1.5", "2023-11-14T22:13:20Z", "SECONDS" for
    // Double, Date, enum keys), and the reader uses only the map's values, each put under its own version converted to the
    // declared key type (decodeVersionedCell, putVersions), as for every other cell of such a property. The
    // declared key type still decides: the decoding parses each key as that type and the rendering compare rejects a key
    // it does not render back to.
    private static boolean isLegacyVersionedText(final byte[] bytes, final boolean isMap, final boolean isContainer) {
        final int len = bytes.length;

        if (!isContainer) {
            return scanLegacyVersionedItem(bytes, 0, len, false) == len;
        } else if (len < 2 || bytes[0] != (isMap ? '{' : '[') || bytes[len - 1] != (isMap ? '}' : ']')) {
            return false;
        } else if (len == 2) {
            return isMap;
        }

        final int end = len - 1; // index of the closing bracket
        int i = 1;

        while (true) {
            if (isMap) {
                if (bytes[i] != '"') {
                    return false;
                }

                i = scanJsonStringContent(bytes, i + 1, end);

                // '"', ':', ' ' and at least the first character of the element
                if (i < 0 || i + 3 >= end || bytes[i] != '"' || bytes[i + 1] != ':' || bytes[i + 2] != ' ') {
                    return false;
                }

                i += 3;
            }

            if (bytes[i] == '"') {
                i = scanLegacyVersionedItem(bytes, i + 1, end, true);

                if (i < 0 || i >= end || bytes[i] != '"') {
                    return false;
                }

                i++;
            } else if (startsWith(bytes, i, end, NULL_TEXT_BYTES)) {
                i += NULL_TEXT_BYTES.length;
            } else {
                return false;
            }

            if (i == end) {
                return true;
            } else if (bytes[i] != ',' || i + 2 >= end || bytes[i + 1] != ' ') {
                return false;
            }

            i += 2;
        }
    }

    // Scans one "version:value" item of legacy versioned text that starts at bytes[from] and ends before `to`: returns the
    // index after it, or -1 if there is none. inJson: the item is the content of a JSON string.
    private static int scanLegacyVersionedItem(final byte[] bytes, final int from, final int to, final boolean inJson) {
        int i = scanLegacyVersion(bytes, from, to);

        if (i < 0 || i + 1 >= to || bytes[i] != ':') {
            return -1;
        }

        i++;

        if (bytes[i] == '[') {
            // canonical byte[] text holds no ']' but its last character, and before it only digits, '-', ',' and ' ' (stopping
            // at anything else keeps the search for the ']' from running through a large value that is no such text)
            int close = i + 1;

            while (close < to && bytes[close] != ']') {
                final byte b = bytes[close];

                if (b != ' ' && b != ',' && b != '-' && (b < '0' || b > '9')) {
                    return -1;
                }

                close++;
            }

            return close < to && scanLegacyByteArrayText(bytes, i, close + 1, null) >= 0 ? close + 1 : -1;
        } else if (startsWith(bytes, i, to, NULL_TEXT_BYTES)) {
            return i + NULL_TEXT_BYTES.length;
        }

        final byte[] marker = inJson ? VERSION_MARKER_PREFIX_IN_JSON_BYTES : VERSION_MARKER_PREFIX_BYTES;

        if (!startsWith(bytes, i, to, marker)) {
            return -1;
        }

        i += marker.length;

        return i < to && (bytes[i] == 'R' || bytes[i] == 'N') ? i + 1 : -1;
    }

    // Scans the content of a JSON string that starts at bytes[from] (just after its opening quote): returns the index of its
    // closing quote, the first '"' before `to` that no backslash escapes (a backslash escapes the byte after it), or -1 if
    // there is none. Which characters the content holds is left to the parser and the rendering compare.
    private static int scanJsonStringContent(final byte[] bytes, final int from, final int to) {
        for (int i = from; i < to; i++) {
            if (bytes[i] == '"') {
                return i;
            } else if (bytes[i] == '\\') {
                i++;
            }
        }

        return -1;
    }

    // Scans the decimal text of a long (as Long.toString writes it: no '+', no leading zeros, no "-0"; its range is left to the
    // parser) that starts at bytes[from] and ends before `to`: returns the index after it, or -1 if there is none.
    private static int scanLegacyVersion(final byte[] bytes, final int from, final int to) {
        final int digitsStart = from < to && bytes[from] == '-' ? from + 1 : from;
        int i = digitsStart;

        // a long has at most 19 digits
        while (i < to && i - digitsStart < 19 && bytes[i] >= '0' && bytes[i] <= '9') {
            i++;
        }

        final int digits = i - digitsStart;

        return digits == 0 || (bytes[digitsStart] == '0' && (digits > 1 || digitsStart > from)) ? -1 : i;
    }

    private static boolean startsWith(final byte[] bytes, final int from, final int to, final byte[] prefix) {
        if (to - from < prefix.length) {
            return false;
        }

        for (int i = 0; i < prefix.length; i++) {
            if (bytes[from + i] != prefix[i]) {
                return false;
            }
        }

        return true;
    }

    // The type the legacy text of a legacyType value is decoded with: the same elements in a container that keeps the order
    // of the text.
    // WHY: the text is compared with the rendering of what it decodes to, and a Map (or Set) property decodes into a HashMap
    // (HashSet), which renders its entries in hash order: {"5": ..., "3": ...}, as a LinkedHashMap wrote it, would render
    // back as {"3": ..., "5": ...} and not be recognized. The decoded container is only iterated by the caller.
    private static Type<?> orderedLegacyVersionedType(final Type<?> legacyType) {
        final List<Type<?>> parameterTypes = legacyType.parameterTypes();

        if (legacyType.isMap()) {
            return N.typeOf("LinkedHashMap<" + parameterTypes.get(0).name() + ", " + parameterTypes.get(1).name() + ">");
        } else if (legacyType.isCollection()) {
            return N.typeOf("List<" + parameterTypes.get(0).name() + ">");
        }

        return legacyType;
    }

    private static void putVersions(final Object decoded, final VersionedMapTarget columnMap) {
        if (decoded instanceof final HBaseColumn<?> column) {
            columnMap.put(column);
        } else {
            for (final Object element : (Collection<?>) decoded) {
                if (element != null) {
                    columnMap.put((HBaseColumn<?>) element);
                }
            }
        }
    }

    // The container of a versioned Map property (Map<K, HBaseColumn<T>>) while a row is read, and how its keys are made: each
    // version is put under its version converted to the declared key type K (see VersionKeyKind).
    private static final class VersionedMapTarget {
        final Map<Object, HBaseColumn<?>> map;
        final VersionKeyKind keyKind;
        final PropInfo propInfo; // for the exception messages

        VersionedMapTarget(final Map<Object, HBaseColumn<?>> map, final VersionKeyKind keyKind, final PropInfo propInfo) {
            this.map = map;
            this.keyKind = keyKind;
            this.propInfo = propInfo;
        }

        void put(final HBaseColumn<?> column) {
            map.put(toVersionKey(column.version(), keyKind, propInfo), column);
        }
    }

    // WHY: every cell of a versioned Map property was put under its version as a Long, whatever key type the property declares,
    // so a Map<String, HBaseColumn<T>> (or Map<Date, ...>, Map<Integer, ...>) property held Long keys: heap pollution, failing
    // with ClassCastException wherever a key was used as declared, and map.get("5") never found version 5. The key kind is
    // decided once per property per row (versionKeyKindOf: a few reference compares, never throws); an unsupported key type,
    // or a version that does not fit the key type exactly, fails with IllegalArgumentException when a cell of the property is
    // read. The writer applies the same rule (checkVersionKeyOnWrite), so this executor never writes a row it cannot read.
    @SuppressWarnings({ "rawtypes", "unchecked" })
    private static VersionedMapTarget newVersionedMapTarget(final PropInfo propInfo) {
        final VersionKeyKind keyKind = versionKeyKindOf(versionKeyClass(propInfo));
        Map<Object, HBaseColumn<?>> map = N.newMap((Class) propInfo.jsonXmlType.javaType());

        // WHY: the decimal texts of versions sort as text in a TreeMap ("10" before "9", "-1" after "-2"); a sorted property keeps
        // its entries in version order, as with Long keys. (A SortedMap class of the property's own keeps its natural order.)
        if (keyKind == VersionKeyKind.STRING) {
            if (map.getClass() == TreeMap.class) {
                map = new TreeMap<>((Comparator) VersionTextOrder.INSTANCE);
            } else if (map.getClass() == ConcurrentSkipListMap.class) {
                map = new ConcurrentSkipListMap<>((Comparator) VersionTextOrder.INSTANCE);
            }
        }

        return new VersionedMapTarget(map, keyKind, propInfo);
    }

    // How the keys of a versioned Map property are made from the versions (epoch-millisecond timestamps) of its HBaseColumn values,
    // by the declared key class: see the class documentation, "Versioned properties".
    private enum VersionKeyKind {
        LONG,
        STRING,
        INTEGER,
        SHORT,
        BYTE,
        DOUBLE,
        FLOAT,
        BIG_INTEGER,
        BIG_DECIMAL,
        DATE,
        SQL_DATE,
        SQL_TIME,
        SQL_TIMESTAMP,
        CALENDAR,
        INSTANT,
        ZONED_DATE_TIME,
        OFFSET_DATE_TIME,
        LOCAL_DATE_TIME,
        UNSUPPORTED
    }

    // the declared key class of the versioned Map property propInfo
    private static Class<?> versionKeyClass(final PropInfo propInfo) {
        return propInfo.jsonXmlType.parameterTypes().get(0).javaType();
    }

    // WHY computed for each use and not cached in a ClassValue: the key classes are mostly JDK classes, and a ClassValue entry on
    // a bootstrap class whose value is loaded by this library's class loader keeps that loader reachable (JDK-8136353), while
    // the lookup is only a few reference compares, once per property per row.
    private static VersionKeyKind versionKeyKindOf(final Class<?> keyClass) {
        if (keyClass.isAssignableFrom(Long.class) || keyClass == long.class) {
            return VersionKeyKind.LONG; // Long, Number, Object, Comparable, Serializable
        } else if (keyClass == String.class || keyClass == CharSequence.class) {
            return VersionKeyKind.STRING;
        } else if (keyClass == Integer.class || keyClass == int.class) {
            return VersionKeyKind.INTEGER;
        } else if (keyClass == Short.class || keyClass == short.class) {
            return VersionKeyKind.SHORT;
        } else if (keyClass == Byte.class || keyClass == byte.class) {
            return VersionKeyKind.BYTE;
        } else if (keyClass == Double.class || keyClass == double.class) {
            return VersionKeyKind.DOUBLE;
        } else if (keyClass == Float.class || keyClass == float.class) {
            return VersionKeyKind.FLOAT;
        } else if (keyClass == BigInteger.class) {
            return VersionKeyKind.BIG_INTEGER;
        } else if (keyClass == BigDecimal.class) {
            return VersionKeyKind.BIG_DECIMAL;
        } else if (keyClass == Date.class) {
            return VersionKeyKind.DATE;
        } else if (keyClass == java.sql.Date.class) {
            return VersionKeyKind.SQL_DATE;
        } else if (keyClass == java.sql.Time.class) {
            return VersionKeyKind.SQL_TIME;
        } else if (keyClass == java.sql.Timestamp.class) {
            return VersionKeyKind.SQL_TIMESTAMP;
        } else if (keyClass == Calendar.class || keyClass == GregorianCalendar.class) {
            return VersionKeyKind.CALENDAR;
        } else if (keyClass == Instant.class) {
            return VersionKeyKind.INSTANT;
        } else if (keyClass == ZonedDateTime.class) {
            return VersionKeyKind.ZONED_DATE_TIME;
        } else if (keyClass == OffsetDateTime.class) {
            return VersionKeyKind.OFFSET_DATE_TIME;
        } else if (keyClass == LocalDateTime.class) {
            return VersionKeyKind.LOCAL_DATE_TIME;
        }

        return VersionKeyKind.UNSUPPORTED;
    }

    /**
     * Checks, before the entity writer ({@code AnyPut.create}, the mapper's {@code put}) queues a cell of the versioned
     * {@code Map} property {@code mapPropInfo} at {@code version}, that reading the cell back can hold it under the property's
     * declared key type (see the class documentation, "Versioned properties"). A version left to the server
     * ({@code HConstants.LATEST_TIMESTAMP}, the default version of an {@link HBaseColumn}) becomes the current time in epoch
     * milliseconds, which an {@code Integer}, {@code Short}, {@code Byte} or {@code Float} key cannot hold.
     *
     * @param version the version the cell is written at
     * @param mapPropInfo the versioned {@code Map} property
     * @throws IllegalArgumentException if the key type is not supported, or cannot hold {@code version} (or, for a version left
     *         to the server, a current timestamp) exactly
     */
    // WHY: the reader rejects such a cell (a key of the wrong class is never put into the map), and the failure loses the whole
    // entity, every other property included, on every later read of the row: the row is refused before anything is written.
    static void checkVersionKeyOnWrite(final long version, final PropInfo mapPropInfo) throws IllegalArgumentException {
        final VersionKeyKind keyKind = versionKeyKindOf(versionKeyClass(mapPropInfo));

        switch (keyKind) {
            case UNSUPPORTED:
                toVersionKey(version, keyKind, mapPropInfo); // throws
                break;
            case INTEGER, SHORT, BYTE, FLOAT:
                if (version == Long.MAX_VALUE) {
                    throw new IllegalArgumentException("A version of the versioned Map property '" + mapPropInfo.name + "' (" + mapPropInfo.jsonXmlType.name()
                            + ") is left to the server (HBaseColumn.valueOf(value) without a version), which"
                            + " stores the current time in epoch milliseconds, and its key type "
                            + ClassUtil.getCanonicalClassName(versionKeyClass(mapPropInfo))
                            + " cannot hold that exactly. Give each HBaseColumn an explicit version that fits, or declare Map<Long, ...>");
                }

                toVersionKey(version, keyKind, mapPropInfo);
                break;
            case DOUBLE:
                // a current timestamp fits a double exactly
                if (version != Long.MAX_VALUE) {
                    toVersionKey(version, keyKind, mapPropInfo);
                }
                break;
            default:
                break; // the key type holds every version
        }
    }

    // The key a version is held under in a versioned Map property with key kind `keyKind`; IllegalArgumentException if the key
    // type is not supported or the version does not fit it exactly (two versions must never share a key).
    private static Object toVersionKey(final long version, final VersionKeyKind keyKind, final PropInfo propInfo) {
        switch (keyKind) {
            case LONG:
                return version;
            case STRING:
                return Long.toString(version);
            case INTEGER:
                if (version == (int) version) {
                    return (int) version;
                }
                break;
            case SHORT:
                if (version == (short) version) {
                    return (short) version;
                }
                break;
            case BYTE:
                if (version == (byte) version) {
                    return (byte) version;
                }
                break;
            case DOUBLE:
                final double d = version;
                // (long) of 2^63 saturates to Long.MAX_VALUE, which (double) rounded up to it
                if (d < 0x1p63 && (long) d == version) {
                    return d;
                }
                break;
            case FLOAT:
                final float f = version;
                if (f < 0x1p63f && (long) f == version) {
                    return f;
                }
                break;
            case BIG_INTEGER:
                return BigInteger.valueOf(version);
            case BIG_DECIMAL:
                return BigDecimal.valueOf(version);
            case DATE:
                return new Date(version);
            case SQL_DATE:
                return new java.sql.Date(version);
            case SQL_TIME:
                return new java.sql.Time(version);
            case SQL_TIMESTAMP:
                return new java.sql.Timestamp(version);
            case CALENDAR:
                final GregorianCalendar calendar = new GregorianCalendar(TimeZone.getTimeZone(ZoneOffset.UTC));
                calendar.setTimeInMillis(version);
                return calendar;
            case INSTANT:
                return Instant.ofEpochMilli(version);
            case ZONED_DATE_TIME:
                return Instant.ofEpochMilli(version).atZone(ZoneOffset.UTC);
            case OFFSET_DATE_TIME:
                return Instant.ofEpochMilli(version).atOffset(ZoneOffset.UTC);
            case LOCAL_DATE_TIME:
                return LocalDateTime.ofInstant(Instant.ofEpochMilli(version), ZoneOffset.UTC);
            default:
                throw new IllegalArgumentException("Unsupported key type " + ClassUtil.getCanonicalClassName(versionKeyClass(propInfo))
                        + " of the versioned Map property '" + propInfo.name + "' (" + propInfo.jsonXmlType.name()
                        + "): its keys are the versions (epoch-millisecond timestamps) of its HBaseColumn values. Declare Map<Long, ...> (or"
                        + " Object, Number, String, Integer, Short, Byte, Double, Float, BigInteger, BigDecimal or a date-time key type)");
        }

        throw new IllegalArgumentException(
                "Version " + version + " of the versioned Map property '" + propInfo.name + "' (" + propInfo.jsonXmlType.name() + ") does not fit its key type "
                        + ClassUtil.getCanonicalClassName(versionKeyClass(propInfo)) + " exactly. Declare Map<Long, ...> to hold every version");
    }

    // The order of a sorted versioned Map property with String keys: the decimal texts of versions (the keys this executor
    // makes) by version, then any other text in natural order. Consistent with equals: distinct version texts are distinct
    // versions.
    private static final class VersionTextOrder implements Comparator<String>, Serializable {
        private static final long serialVersionUID = 1L;

        static final VersionTextOrder INSTANCE = new VersionTextOrder();

        @Override
        public int compare(final String a, final String b) {
            final boolean isVersionA = isVersionText(a);
            final boolean isVersionB = isVersionText(b);

            if (isVersionA && isVersionB) {
                return Long.compare(Long.parseLong(a), Long.parseLong(b));
            } else if (isVersionA || isVersionB) {
                return isVersionA ? -1 : 1;
            }

            return a.compareTo(b);
        }

        // Whether s is the decimal text of a long as Long.toString writes it (no '+', no leading zeros, no "-0").
        private static boolean isVersionText(final String s) {
            final int len = s.length();
            final int start = len > 0 && s.charAt(0) == '-' ? 1 : 0;
            final int digits = len - start;

            if (digits == 0 || digits > 19 || (s.charAt(start) == '0' && (digits > 1 || start == 1))) {
                return false;
            }

            for (int i = start; i < len; i++) {
                final char ch = s.charAt(i);

                if (ch < '0' || ch > '9') {
                    return false;
                }
            }

            // 19 digits may exceed the range of a long; texts of the same length compare as their numbers
            return digits < 19 || s.compareTo(start == 1 ? "-9223372036854775808" : "9223372036854775807") <= 0;
        }

        private Object readResolve() {
            return INSTANCE;
        }
    }

    private static void addVersions(final Object decoded, final Collection<HBaseColumn<?>> columnColl) {
        if (decoded instanceof final HBaseColumn<?> column) {
            columnColl.add(column);
        } else {
            for (final Object element : (Collection<?>) decoded) {
                if (element != null) {
                    columnColl.add((HBaseColumn<?>) element);
                }
            }
        }
    }

    // The nested bean the property propInfo of entity holds, to be filled in place. A read-only field-backed property (a field
    // without a setter under @AccessFieldByMethod, the only field-backed property that is read-only) is read through its field.
    // WHY: its getter may return a copy (or build a new view on each call), which the read-only property cannot be assigned
    // back, so every cell of the nested bean was lost, also for a row AnyPut.create wrote. Its getter is read only when the field
    // cannot be made accessible.
    private static Object getHeldNestedBean(final PropInfo propInfo, final Object entity) {
        final Field field = propInfo.field;

        if (isReadOnlyProperty(propInfo) && field != null && !Modifier.isStatic(field.getModifiers())) {
            try {
                if (field.canAccess(entity) || field.trySetAccessible()) {
                    return field.get(entity);
                }
            } catch (final IllegalAccessException | SecurityException e) {
                // read through the getter below
            }
        }

        return propInfo.getPropValue(entity);
    }

    // A getter-only (computed) property, e.g. on an @Entity class or, since abacus-common 8.1.0, inherited from an
    // @Entity superclass, is in propInfoList, so AnyPut.create writes its value as a cell; but PropInfo.setPropValue
    // throws UnsupportedOperationException for it. Its cells are skipped on read, as the JSON parser does. Use the
    // (public since abacus-common 8.2) PropInfo flag itself: since 8.2 a field-backed @AccessFieldByMethod property
    // without a setter is read-only too, which the former "no field and SERIALIZE_ONLY" approximation missed.
    // Deliberately NOT jsonXmlExpose: the JSON/XML direction is a serialization hint, not a write path. A declared
    // SERIALIZE_ONLY property with a setter is written on read (as DynamoDB item mapping does), and a read-only
    // property is skipped even when its field declares DESERIALIZE_ONLY (setPropValue would still throw).
    private static boolean isReadOnlyProperty(final PropInfo propInfo) {
        return propInfo.isReadOnlyProperty;
    }

    // The BeanInfo that the cells of the flattened nested bean propInfo (of class propEntityClass) are read with.
    // WHY the property's parameterized type, not just its class: for a generic nested bean (a Pair<String, Integer>, or a
    // Holder<T> whose T the entity binds) the class's BeanInfo types each type-variable property as its erasure, so a cell
    // was stored as a String into a property bound to Integer (heap pollution: ClassCastException where it is read), and a
    // bound such as N extends Number failed. The parameterized BeanInfo resolves them, as the JSON parser reads such a bean.
    // Only a fully concrete type is used: a wildcard or unresolved type variable keeps the class's BeanInfo, as before.
    // AnyPut.create writes nested beans with the same BeanInfo, so both sides type a generic nested bean alike.
    static BeanInfo getNestedBeanInfo(final PropInfo propInfo, final Class<?> propEntityClass) {
        final java.lang.reflect.Type reflectType = propInfo.jsonXmlType.reflectType();

        return reflectType instanceof ParameterizedType && isConcreteType(reflectType) ? ParserUtil.getBeanInfo(reflectType)
                : ParserUtil.getBeanInfo(propEntityClass);
    }

    // Whether type is a class, or a parameterized type whose type arguments are all concrete (no wildcard, type variable or
    // generic array type at any depth).
    private static boolean isConcreteType(final java.lang.reflect.Type type) {
        if (type instanceof Class) {
            return true;
        } else if (type instanceof final ParameterizedType parameterizedType) {
            for (final java.lang.reflect.Type typeArgument : parameterizedType.getActualTypeArguments()) {
                if (!isConcreteType(typeArgument)) {
                    return false;
                }
            }

            return true;
        }

        return false;
    }

    // The nested bean (or immutable nested bean's intermediate result) that toValue created for propInfo in the current row, or the
    // instance the property already held that toValue fills in place, or null. A row has few nested beans, so a list scanned by
    // PropInfo identity (one instance per property of the entity's BeanInfo, whatever name variant reached it) is cheaper per row
    // and per cell than a map.
    private static Object findNestedBeanResult(final List<Tuple3<PropInfo, BeanInfo, Object>> nestedBeanResults, final PropInfo propInfo) {
        if (nestedBeanResults != null) {
            for (int i = 0, size = nestedBeanResults.size(); i < size; i++) {
                final Tuple3<PropInfo, BeanInfo, Object> nestedBeanResult = nestedBeanResults.get(i);

                if (nestedBeanResult._1 == propInfo) {
                    return nestedBeanResult._3;
                }
            }
        }

        return null;
    }

    // Records a versioned Collection/Map container to be assigned to propInfo of owner after the last cell (see toValue).
    private static List<Tuple3<Object, PropInfo, Object>> deferVersionedContainer(final List<Tuple3<Object, PropInfo, Object>> versionedContainers,
            final Object owner, final PropInfo propInfo, final Object container) {
        final List<Tuple3<Object, PropInfo, Object>> result = versionedContainers == null ? new ArrayList<>() : versionedContainers;

        result.add(Tuple.of(owner, propInfo, container));

        return result;
    }

    @SuppressWarnings("rawtypes")
    private static Collection<HBaseColumn<?>> newVersionedCollection(final Class<? extends Collection> collectionClass) {
        // WHY: ArrayBlockingQueue has no no-args constructor, so N.newCollection threw for such a property (which AnyPut.create
        // writes), and its capacity must hold every version of the row: buffer the versions and build the queue once, sized to them.
        if (collectionClass == ArrayBlockingQueue.class) {
            return new BufferedVersionedList(null);
        }

        final Collection<HBaseColumn<?>> collection = N.newCollection(collectionClass);

        // Keep the factory's original instance and any seeded contents. Subclasses retain their per-cell add behavior.
        return collection.getClass() == CopyOnWriteArrayList.class ? new BufferedVersionedList((CopyOnWriteArrayList<HBaseColumn<?>>) collection) : collection;
    }

    private static final class BufferedVersionedList extends ArrayList<HBaseColumn<?>> {
        private static final long serialVersionUID = 1L;

        // null for an ArrayBlockingQueue property, created by finish()
        private final CopyOnWriteArrayList<HBaseColumn<?>> target;

        BufferedVersionedList(final CopyOnWriteArrayList<HBaseColumn<?>> target) {
            this.target = target;
        }

        Collection<HBaseColumn<?>> finish() {
            if (target == null) {
                return new ArrayBlockingQueue<>(Math.max(1, size()), false, this);
            }

            // Per-cell additions to the target copy the entire prefix; append the completed buffer only once.
            target.addAll(this);
            return target;
        }
    }

    private static byte[] copyOf(final byte[] bytes, final int offset, final int len) {
        final byte[] result = new byte[len];
        System.arraycopy(bytes, offset, result, 0, len);
        return result;
    }

    /**
     * Verifies that {@code targetType} is a JavaBean entity class with getter/setter methods.
     *
     * @param targetType the class to validate
     * @throws IllegalArgumentException if {@code targetType} is not a bean class or is a {@link Map}
     */
    static void checkEntityClass(final Class<?> targetType) throws IllegalArgumentException {
        // The Map clause is defensive: Beans.isBeanClass accepts an @Entity-annotated Map subclass, but the only caller
        // (AnyPut's entity-metadata resolution) is reached only after AnyPut.checkNotMap rejected a Map entity, so no Map
        // class gets here through the public API.
        if (!Beans.isBeanClass(targetType) || Map.class.isAssignableFrom(targetType)) {
            throw new IllegalArgumentException(
                    "Unsupported type: " + ClassUtil.getCanonicalClassName(targetType) + ". Only bean classes with getter/setter methods are supported");
        }
    }

    private static String formatName(final String name, final NamingPolicy namingPolicy) {
        return namingPolicy == NamingPolicy.CAMEL_CASE ? name : namingPolicy.convert(name);
    }

    /**
     * Opens a fresh {@link Table} handle for {@code tableName} from this executor's
     * {@link Connection}.
     *
     * <p>Useful for direct access to HBase APIs that are not surfaced by this executor.
     * Note that {@link Connection#getTable(TableName)} returns a new lightweight wrapper
     * on each call — it does not validate that the table exists.</p>
     *
     * <p><strong>Resource ownership:</strong> the caller owns the returned {@link Table}
     * and must close it (typically via try-with-resources) to release any associated
     * region locator/thread-local resources.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (Table table = executor.getTable("users")) {
     *     Result result = table.get(new Get(Bytes.toBytes("user123")));
     *     // process result
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @return a new {@link Table} handle for {@code tableName}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules
     * @throws UncheckedIOException if obtaining the table from the connection fails with an {@link IOException}
     * @see Table
     * @see org.apache.hadoop.hbase.TableName
     */
    public Table getTable(final String tableName) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);

        return getTable(TableName.valueOf(tableName), tableName);
    }

    private Table getTable(final TableName hbaseTableName, final String tableName) throws UncheckedIOException {
        if (logger.isDebugEnabled()) {
            logger.debug("Acquiring HBase table: {}", tableName);
        }

        try {
            return conn.getTable(hbaseTableName);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @SuppressWarnings("rawtypes")
    private final Map<Class<?>, HBaseMapper> mapperPool = new ConcurrentHashMap<>();

    /**
     * Returns the cached typed {@link HBaseMapper} for {@code targetEntityClass}, resolving
     * the table name from the class's {@code @Table} annotation.
     *
     * <p>The returned mapper is cached per entity class on this executor and uses
     * {@link NamingPolicy#CAMEL_CASE}. The entity class requirements are:</p>
     * <ul>
     *   <li>Annotated with {@code @Table} (from
     *       {@code com.landawn.abacus.annotation}, {@code javax.persistence}, or
     *       {@code jakarta.persistence}) to supply the HBase table name</li>
     *   <li>Exactly one ID property (used as the row key): marked with {@code @Id}, or, when no
     *       property is annotated, a conventionally typed property named {@code id}</li>
     *   <li>JavaBean conventions (getters/setters)</li>
     * </ul>
     *
     * <p>If no {@code @Table} annotation is present, use
     * {@link #mapper(Class, String, NamingPolicy)} to supply the table name explicitly.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * @Table("users")
     * public class User {
     *     @Id
     *     private String id;
     *     private String name;
     *     // getters and setters
     * }
     *
     * HBaseMapper<User, String> userMapper = executor.mapper(User.class);
     * User user = userMapper.get("user123");
     * userMapper.put(user);
     * }</pre>
     *
     * @param <T> the entity type
     * @param <K> the row key type
     * @param targetEntityClass an entity class carrying a {@code @Table} annotation; must not be {@code null}
     * @return a cached typed mapper for the specified entity class
     * @throws IllegalArgumentException if {@code targetEntityClass} is {@code null}, is not a bean class (a {@link Map}, even an
     *         {@code @Entity}-annotated {@code Map} subclass, is not one), lacks a nonempty {@code @Table} name, or
     *         declares zero or multiple ID properties
     * @see HBaseMapper
     * @see #mapper(Class, String, NamingPolicy)
     */
    public <T, K> HBaseMapper<T, K> mapper(final Class<T> targetEntityClass) throws IllegalArgumentException {
        N.checkArgNotNull(targetEntityClass, cs.targetEntityClass);

        @SuppressWarnings("rawtypes")
        HBaseMapper mapper = mapperPool.get(targetEntityClass);

        if (mapper == null) {
            // The HBaseMapper constructor (via mapper(Class, String, NamingPolicy)) makes the same two checks; they are made
            // here first only so that a non-bean class gets this message instead of ParserUtil.getBeanInfo's "Not a bean class",
            // and an @Entity Map subclass without @Table this one instead of the missing-@Table one (all IllegalArgumentException).
            N.checkArgument(Beans.isBeanClass(targetEntityClass), "{} is not an entity class with getter/setter method",
                    ClassUtil.getCanonicalClassName(targetEntityClass));
            N.checkArgument(!Map.class.isAssignableFrom(targetEntityClass), "{} is a Map, not an entity class with getter/setter method",
                    ClassUtil.getCanonicalClassName(targetEntityClass));

            final BeanInfo entityInfo = ParserUtil.getBeanInfo(targetEntityClass);

            if (entityInfo.tableName.isEmpty()) {
                throw new IllegalArgumentException("Entity class " + ClassUtil.getCanonicalClassName(targetEntityClass)
                        + " must be annotated with @Table (com.landawn.abacus.annotation, javax.persistence, or jakarta.persistence). Alternatively, use HBaseExecutor.mapper(Class<T> targetEntityClass, String tableName, NamingPolicy namingPolicy)");
            }

            mapper = mapper(targetEntityClass, entityInfo.tableName.get(), NamingPolicy.CAMEL_CASE);

            mapperPool.put(targetEntityClass, mapper);
        }

        return mapper;
    }

    /**
     * Builds a fresh {@link HBaseMapper} with an explicit table name and naming policy.
     *
     * <p>Use this overload when the entity class has no {@code @Table} annotation or when
     * you need a non-default naming policy. The returned mapper is <em>not</em> cached on
     * this executor (in contrast to {@link #mapper(Class)}).</p>
     *
     * <p>The naming policy controls how Java property names map to HBase column-family /
     * qualifier strings (e.g. {@link NamingPolicy#CAMEL_CASE} preserves names,
     * {@link NamingPolicy#SNAKE_CASE} converts {@code fieldName} to {@code field_name}).
     * A {@code null} {@code namingPolicy} is treated as {@link NamingPolicy#CAMEL_CASE}.
     * The policy is applied when entities are written ({@link HBaseMapper#put(Object)} and
     * {@link HBaseMapper#put(Collection)}); when reading, cells named under any supported
     * naming policy are recognized, so a mapper can read rows written with a different policy. A name that
     * several properties produce under different policies is ambiguous: a property's own name or explicit
     * {@code @ColumnFamily}/{@code @Column} name wins over another property's policy variant of it. A cell that only one
     * property writes, under any policy, is read back into that property unless its name is also mapped to another property
     * of that family; a cell that several properties can write reads back into only one of them (see
     * {@link HBaseExecutor#toEntity(Result, Class)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * HBaseMapper<User, String> mapper = executor.mapper(
     *     User.class,
     *     "user_table",
     *     NamingPolicy.SNAKE_CASE
     * );
     * }</pre>
     *
     * @param <T> the entity type
     * @param <K> the row key type
     * @param targetEntityClass the entity class to map (must be a JavaBean class with exactly one ID property: an {@code @Id} property or,
     *        when no property is annotated, a conventionally typed property named {@code id}); must not be {@code null}
     * @param tableName the HBase table name to bind the mapper to; must not be {@code null} or empty
     * @param namingPolicy the naming policy for column name conversion; {@code null} maps to {@link NamingPolicy#CAMEL_CASE}
     * @return a configured (non-cached) typed mapper for the specified entity class and table
     * @throws IllegalArgumentException if {@code targetEntityClass} is {@code null} or is not a bean
     *         class (a {@link Map}, even an {@code @Entity}-annotated {@code Map} subclass, is not one), has no ID property, or has more
     *         than one ID property; or if
     *         {@code tableName} is {@code null} or empty
     * @see NamingPolicy
     * @see HBaseMapper
     */
    public <T, K> HBaseMapper<T, K> mapper(final Class<T> targetEntityClass, final String tableName, final NamingPolicy namingPolicy)
            throws IllegalArgumentException {
        return new HBaseMapper<>(targetEntityClass, this, tableName, namingPolicy);
    }

    private static void closeQuietly(final Table table) {
        IOUtil.closeQuietly(table);
    }

    // There is no too much benefit to add method for "Object rowKey"
    // And it may cause error because the "Object" is ambiguous to any type.
    /**
     * Tests whether the row identified by {@code rowKey} has any cells.
     *
     * <p>Package-private convenience overload delegating to {@link #exists(String, AnyGet)};
     * {@code rowKey} is converted to bytes via {@link #toRowKeyBytes(Object)}.</p>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key to check
     * @return {@code true} if the row has one or more cells, {@code false} otherwise
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)}) or an
     *         empty value wrapper such as {@code Optional.empty()} (which has no byte representation), or its byte representation is empty
     *         or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
     */
    boolean exists(final String tableName, final Object rowKey) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return exists(hbaseTableName, tableName, new Get(toRowKeyBytes(rowKey)));
    }

    /**
     * Tests whether the specified Get operation would return any results.
     *
     * <p>This method performs a server-side existence check without transferring any data
     * to the client, making it more efficient than retrieving the full result when you only
     * need to know if data exists.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Get get = new Get(Bytes.toBytes("user123"));
     * get.addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"));
     * boolean exists = executor.exists("users", get);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param get the Get operation to test for existence; must not be {@code null}
     * @return {@code true} if the Get operation would return results, {@code false} otherwise
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code get} is {@code null}
     * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
     * @see Get
     */
    public boolean exists(final String tableName, final Get get) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(get, cs.get);

        return exists(hbaseTableName, tableName, get);
    }

    private boolean exists(final TableName hbaseTableName, final String tableName, final Get get) throws UncheckedIOException {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            return table.exists(get);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Tests whether the specified Get operations would return any results.
     *
     * <p>This method performs batch server-side existence checks for multiple Get operations
     * without transferring cell values to the client, making it efficient for checking existence
     * of multiple rows or cells. An empty list returns immediately without acquiring a table
     * handle.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Get> gets = Arrays.asList(
     *     new Get(Bytes.toBytes("user123")),
     *     new Get(Bytes.toBytes("user456"))
     * );
     * List<Boolean> results = executor.exists("users", gets);
     * // results.get(0) == true if user123 exists
     * // results.get(1) == true if user456 exists
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param gets the list of Get operations to test for existence; must not be {@code null}
     * @return a list of Boolean values in the same order as {@code gets}, where the i-th entry
     *         is {@code true} if the i-th Get would match one or more cells, {@code false}
     *         otherwise; an empty input produces an empty list
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code gets} is {@code null}
     * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
     * @throws NullPointerException if the HBase client dereferences a null operation in {@code gets}
     * @see Get
     */
    public List<Boolean> exists(final String tableName, final List<Get> gets) throws IllegalArgumentException, UncheckedIOException, NullPointerException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(gets, cs.gets);

        return exists(hbaseTableName, tableName, gets);
    }

    private List<Boolean> exists(final TableName hbaseTableName, final String tableName, final List<Get> gets) throws UncheckedIOException {
        if (gets.isEmpty()) {
            return new ArrayList<>();
        }

        final Table table = getTable(hbaseTableName, tableName);

        try {
            // A null array (a Table implementation or mock that returns none) is read as no results, as earlier versions
            // did through BooleanList.of, instead of failing with a NullPointerException here.
            final boolean[] flags = N.nullToEmpty(table.exists(gets));
            final List<Boolean> result = new ArrayList<>(flags.length);

            for (final boolean flag : flags) {
                result.add(flag);
            }

            return result;
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Tests whether the specified AnyGet operation would return any results.
     *
     * <p>This is a convenience wrapper around {@link #exists(String, Get)} that accepts
     * an AnyGet instance, which provides a fluent API for building Get operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * boolean exists = executor.exists("users", AnyGet.of("user123"));   // true if user123 has any cell
     *
     * // Narrow the existence check to a single column
     * boolean hasEmail = executor.exists("users", AnyGet.of("user123").addColumn("info", "email"));
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param anyGet the AnyGet operation to test for existence; must not be {@code null}
     * @return {@code true} if the Get operation would return results, {@code false} otherwise
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyGet} is {@code null}
     * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
     * @see AnyGet
     * @see #exists(String, Get)
     */
    public boolean exists(final String tableName, final AnyGet anyGet) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(anyGet, cs.anyGet);

        return exists(hbaseTableName, tableName, anyGet.val());
    }

    /**
     * Tests whether the specified AnyGet operations would return any results.
     *
     * <p>This is a convenience wrapper around {@link #exists(String, List)} that accepts
     * a collection of AnyGet instances for batch existence checking.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Boolean> results = executor.exists("users",
     *         N.asList(AnyGet.of("user123"), AnyGet.of("user456")));
     * // results.get(0) == true if user123 exists; results.get(1) == true if user456 exists
     *
     * // An empty collection yields an empty result list (no server round trip needed)
     * List<Boolean> empty = executor.exists("users", N.<AnyGet> emptyList());   // returns [] (empty list)
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param anyGets the collection of AnyGet operations to test for existence; must not be
     *        {@code null} and must not contain {@code null} elements
     * @return a list of Boolean values corresponding to each AnyGet operation
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyGets} is {@code null} or contains a {@code null} element
     * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
     * @see AnyGet
     * @see #exists(String, List)
     */
    public List<Boolean> exists(final String tableName, final Collection<AnyGet> anyGets) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return exists(hbaseTableName, tableName, AnyGet.toGet(anyGets));
    }

    // There is no too much benefit to add method for "Object rowKey"
    // And it may cause error because the "Object" is ambiguous to any type.
    /**
     * Retrieves the row identified by {@code rowKey}.
     *
     * <p>Package-private convenience overload delegating to {@link #get(String, AnyGet)};
     * {@code rowKey} is converted to bytes via {@link #toRowKeyBytes(Object)}.</p>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key of the row to retrieve
     * @return the HBase Result containing the retrieved data, or a present-but-{@linkplain Result#isEmpty() empty} Result if the row does not exist
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)}) or an
     *         empty value wrapper such as {@code Optional.empty()} (which has no byte representation), or its byte representation is empty
     *         or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     */
    Result get(final String tableName, final Object rowKey) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return get(hbaseTableName, tableName, new Get(toRowKeyBytes(rowKey)));
    }

    /**
     * Retrieves data from HBase using the specified Get operation.
     *
     * <p>This method executes the Get operation against the specified table and returns
     * the raw HBase Result. The Result can then be processed manually or converted to
     * an entity using the {@link #toEntity(Result, Class)} method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Get get = new Get(Bytes.toBytes("user123"));
     * get.addFamily(Bytes.toBytes("info"));
     * Result result = executor.get("users", get);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param get the Get operation specifying what data to retrieve; must not be {@code null}
     * @return the HBase Result containing the retrieved data, or empty Result if no data found
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code get} is {@code null}
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     * @see Get
     * @see Result
     */
    public Result get(final String tableName, final Get get) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(get, cs.get);

        return get(hbaseTableName, tableName, get);
    }

    private Result get(final TableName hbaseTableName, final String tableName, final Get get) throws UncheckedIOException {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            return table.get(get);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Retrieves multiple rows of data from HBase using a batch of Get operations.
     *
     * <p>This method executes multiple Get operations in a single batch call, which is more
     * efficient than executing them individually. The results are returned in the same order
     * as the input Get operations. An empty list returns immediately without acquiring a table
     * handle.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Get> gets = Arrays.asList(
     *     new Get(Bytes.toBytes("user123")),
     *     new Get(Bytes.toBytes("user456"))
     * );
     * List<Result> results = executor.get("users", gets);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param gets the list of Get operations to execute; must not be {@code null}
     * @return a list of Results in the same order as {@code gets}; entries for rows that
     *         do not exist are present in the list but are {@linkplain Result#isEmpty() empty};
     *         an empty input produces an empty list
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code gets} is {@code null}
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     * @throws NullPointerException if the HBase client dereferences a null operation in {@code gets}
     * @see Get
     * @see Result
     */
    public List<Result> get(final String tableName, final List<Get> gets) throws IllegalArgumentException, UncheckedIOException, NullPointerException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(gets, cs.gets);

        return get(hbaseTableName, tableName, gets);
    }

    private List<Result> get(final TableName hbaseTableName, final String tableName, final List<Get> gets) throws UncheckedIOException {
        if (gets.isEmpty()) {
            return new ArrayList<>();
        }

        final Table table = getTable(hbaseTableName, tableName);

        try {
            return N.toList(table.get(gets));
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Retrieves data from HBase using an AnyGet operation.
     *
     * <p>This is a convenience wrapper around {@link #get(String, Get)} that accepts
     * an AnyGet instance, which provides a fluent API for building Get operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Result result = executor.get("users", AnyGet.of("user123"));
     * if (!result.isEmpty()) {
     *     // process the cells of the row
     * }
     *
     * // A non-existent row yields a present-but-empty Result (never null)
     * Result missing = executor.get("users", AnyGet.of("no_such_row"));   // missing.isEmpty() == true
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param anyGet the AnyGet operation specifying what data to retrieve; must not be {@code null}
     * @return the HBase Result containing the retrieved data, or a present-but-{@linkplain Result#isEmpty() empty} Result if the row does not exist
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyGet} is {@code null}
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     * @see AnyGet
     * @see #get(String, Get)
     */
    public Result get(final String tableName, final AnyGet anyGet) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(anyGet, cs.anyGet);

        return get(hbaseTableName, tableName, anyGet.val());
    }

    /**
     * Retrieves multiple rows of data from HBase using a collection of AnyGet operations.
     *
     * <p>This is a convenience wrapper around {@link #get(String, List)} that accepts
     * a collection of AnyGet instances for batch retrieval.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Result> results = executor.get("users",
     *         N.asList(AnyGet.of("user123"), AnyGet.of("user456")));
     * // results is positionally aligned with the input; entries for missing rows are empty Results
     *
     * // An empty collection yields an empty result list
     * List<Result> empty = executor.get("users", N.<AnyGet> emptyList());   // returns [] (empty list)
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param anyGets the collection of AnyGet operations to execute; must not be {@code null} and
     *        must not contain {@code null} elements
     * @return a list of Results positionally aligned with {@code anyGets}; entries for rows that
     *         do not exist are present in the list but are {@linkplain Result#isEmpty() empty}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyGets} is {@code null} or contains a {@code null} element
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     * @see AnyGet
     * @see #get(String, List)
     */
    public List<Result> get(final String tableName, final Collection<AnyGet> anyGets) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return get(hbaseTableName, tableName, AnyGet.toGet(anyGets));
    }

    // There is no too much benefit to add method for "Object rowKey"
    // And it may cause error because the "Object" is ambiguous to any type.
    /**
     * Retrieves the row identified by {@code rowKey} and converts it to {@code targetType}.
     *
     * <p>Package-private convenience overload delegating to
     * {@link #get(String, AnyGet, Class)}; {@code rowKey} is converted to bytes via
     * {@link #toRowKeyBytes(Object)}.</p>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table
     * @param rowKey the row key of the row to retrieve
     * @param targetType the class to convert the result to
     * @return the converted object of the specified type, or the type's default value if the row does not exist
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)}) or an
     *         empty value wrapper such as {@code Optional.empty()} (which has no byte representation), or its byte representation is empty
     *         or exceeds 32,767 bytes; also if {@code targetType} is
     *         {@code null}, a result is requested as a {@link Map}, a scalar result contains more than one cell, or the target bean has invalid
     *         row-key metadata
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     */
    <T> T get(final String tableName, final Object rowKey, final Class<T> targetType) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        final Get get = new Get(toRowKeyBytes(rowKey));
        N.checkArgNotNull(targetType, cs.targetType);

        return toValue(get(hbaseTableName, tableName, get), targetType);
    }

    /**
     * Retrieves and converts HBase data to the specified target type.
     *
     * <p>This method combines data retrieval and type conversion in a single operation.
     * It executes the Get operation and automatically converts the result to the specified
     * target type using the configured mapping strategy.</p>
     *
     * <p>Supports conversion to:</p>
     * <ul>
     * <li>Entity classes with getter/setter methods</li>
     * <li>Basic value types (String, Integer, Long, Date, etc.)</li>
     * <li>Custom types with appropriate type converters</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Get get = new Get(Bytes.toBytes("user123"));
     * User user = executor.get("users", get, User.class);
     *
     * // A single-value target needs a Result with at most one cell, so select exactly one column
     * Get nameGet = new Get(Bytes.toBytes("user123")).addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"));
     * String userName = executor.get("users", nameGet, String.class);   // the info:name cell value
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table
     * @param get the Get operation specifying what data to retrieve; must not be {@code null}
     * @param targetType the class to convert the result to
     * @return the converted object of the specified type, or null/default if no data found
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code get} or {@code targetType} is {@code null}, a result is requested as a {@link Map}, a scalar result contains more
     *         than one cell, or the target bean has invalid row-key metadata
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     * @see #get(String, Get)
     * @see #toEntity(Result, Class)
     */
    public <T> T get(final String tableName, final Get get, final Class<T> targetType) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(get, cs.get);
        N.checkArgNotNull(targetType, cs.targetType);

        return toValue(get(hbaseTableName, tableName, get), targetType);
    }

    /**
     * Retrieves multiple rows and converts them to the specified target type.
     *
     * <p>This method executes multiple Get operations in batch and converts each result
     * to the specified target type using the configured mapping strategy.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Get> gets = Arrays.asList(
     *     new Get(Bytes.toBytes("user123")),
     *     new Get(Bytes.toBytes("user456"))
     * );
     * List<User> users = executor.get("users", gets, User.class);
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table
     * @param gets the list of Get operations to execute; must not be {@code null}
     * @param targetType the class to convert each result to
     * @return a list of converted objects of the specified type. Empty results (rows that
     *         did not exist) are skipped, so the returned list may contain fewer elements
     *         than {@code gets} and does not necessarily correspond positionally to it.
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code gets} or {@code targetType} is {@code null}, a nonempty result is requested as a {@link Map}, a scalar result
     *         contains more than one cell, or the target bean has invalid row-key metadata
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     * @throws NullPointerException if the HBase client dereferences a null operation in {@code gets}
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     * @see #get(String, List)
     * @see #toEntity(Result, Class)
     */
    public <T> List<T> get(final String tableName, final List<Get> gets, final Class<T> targetType)
            throws IllegalArgumentException, UncheckedIOException, NullPointerException, RuntimeException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(gets, cs.gets);
        N.checkArgNotNull(targetType, cs.targetType);

        return toList(get(hbaseTableName, tableName, gets), targetType);
    }

    /**
     * Retrieves and converts HBase data to the specified target type using an AnyGet operation.
     *
     * <p>This is a convenience wrapper that combines {@link #get(String, AnyGet)} with
     * automatic type conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = executor.get("users", AnyGet.of("user123"), User.class);   // null if the row is missing
     *
     * // A non-existent row converts to the target type's default value (null for a bean)
     * User missing = executor.get("users", AnyGet.of("no_such_row"), User.class);   // returns null
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table
     * @param anyGet the AnyGet operation specifying what data to retrieve; must not be {@code null}
     * @param targetType the class to convert the result to; must not be {@code null}
     * @return the converted object of the specified type
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyGet} is {@code null}; also if {@code targetType} is {@code null}, a result is requested as a {@link Map}, a scalar
     *         result contains more than one cell, or the target bean has invalid row-key metadata
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     * @see AnyGet
     * @see #get(String, Get, Class)
     */
    public <T> T get(final String tableName, final AnyGet anyGet, final Class<T> targetType)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(anyGet, cs.anyGet);
        N.checkArgNotNull(targetType, cs.targetType);

        return toValue(get(hbaseTableName, tableName, anyGet.val()), targetType);
    }

    /**
     * Retrieves multiple rows using AnyGet operations and converts them to the specified target type.
     *
     * <p>This is a convenience wrapper that combines {@link #get(String, Collection)} with
     * automatic batch type conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = executor.get("users",
     *         N.asList(AnyGet.of("user123"), AnyGet.of("user456")), User.class);
     * // rows that do not exist are skipped, so users may be shorter than the input
     *
     * // An empty collection yields an empty result list
     * List<User> empty = executor.get("users", N.<AnyGet> emptyList(), User.class);   // returns [] (empty list)
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table
     * @param anyGets the collection of AnyGet operations to execute; must not be {@code null} and
     *        must not contain {@code null} elements
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a list of converted objects of the specified type. Empty results (rows that
     *         did not exist) are skipped, so the returned list may contain fewer elements
     *         than {@code anyGets} and does not necessarily correspond positionally to it.
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyGets} is {@code null} or contains a {@code null} element; also if {@code targetType} is {@code null}, a nonempty
     *         result is requested as a {@link Map}, a scalar result contains more than one cell, or the target bean has invalid row-key metadata
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     * @see AnyGet
     * @see #get(String, List, Class)
     */
    public <T> List<T> get(final String tableName, final Collection<AnyGet> anyGets, final Class<T> targetType)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        final List<Get> gets = AnyGet.toGet(anyGets);
        N.checkArgNotNull(targetType, cs.targetType);

        return toList(get(hbaseTableName, tableName, gets), targetType);
    }

    /**
     * Performs a scan operation on the specified column family and returns a stream of Results.
     *
     * <p>This convenience method creates a Scan operation that retrieves all columns from
     * the specified column family across all rows in the table.</p>
     *
     * <p>The returned stream is lazy and owns the underlying table/scanner; always close it
     * (a try-with-resources block) to avoid leaking the table connection.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (Stream<Result> stream = executor.scan("users", "info")) {
     *     long count = stream.count();   // number of rows that have at least one cell in family "info"
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param family the name of the column family to scan; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
     * @return a lazy stream of HBase Results from the scan operation
     * @throws IllegalArgumentException if {@code tableName} is {@code null}
     * @see #scan(String, Scan)
     */
    public Stream<Result> scan(final String tableName, final String family) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);

        return scan(tableName, AnyScan.create().addFamily(family));
    }

    /**
     * Performs a scan operation on a specific column and returns a stream of Results.
     *
     * <p>This convenience method creates a Scan operation that retrieves only the specified
     * column (family:qualifier) across all rows in the table.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Each emitted Result carries only the info:email column
     * try (Stream<Result> stream = executor.scan("users", "info", "email")) {
     *     List<Result> rows = stream.toList();
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param family the name of the column family; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
     * @param qualifier the column qualifier
     * @return a lazy stream of HBase Results from the scan operation
     * @throws IllegalArgumentException if {@code tableName} is {@code null}
     * @see #scan(String, Scan)
     */
    public Stream<Result> scan(final String tableName, final String family, final String qualifier) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);

        return scan(tableName, AnyScan.create().addColumn(family, qualifier));
    }

    /**
     * Performs a scan operation on the specified column family (byte array) and returns a stream of Results.
     *
     * <p>This is the byte array version of {@link #scan(String, String)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (Stream<Result> stream = executor.scan("users", Bytes.toBytes("info"))) {
     *     long count = stream.count();
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param family the column family as a byte array; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
     * @return a lazy stream of HBase Results from the scan operation
     * @throws IllegalArgumentException if {@code tableName} is {@code null}
     * @see #scan(String, Scan)
     */
    public Stream<Result> scan(final String tableName, final byte[] family) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);

        return scan(tableName, AnyScan.create().addFamily(family));
    }

    /**
     * Performs a scan operation on a specific column (byte arrays) and returns a stream of Results.
     *
     * <p>This is the byte array version of {@link #scan(String, String, String)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (Stream<Result> stream = executor.scan("users",
     *         Bytes.toBytes("info"), Bytes.toBytes("email"))) {
     *     List<Result> rows = stream.toList();
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param family the column family as a byte array; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
     * @param qualifier the column qualifier as a byte array
     * @return a lazy stream of HBase Results from the scan operation
     * @throws IllegalArgumentException if {@code tableName} is {@code null}
     * @see #scan(String, Scan)
     */
    public Stream<Result> scan(final String tableName, final byte[] family, final byte[] qualifier) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);

        return scan(tableName, AnyScan.create().addColumn(family, qualifier));
    }

    /**
     * Performs a scan operation using an AnyScan specification and returns a stream of Results.
     *
     * <p>This is a convenience wrapper around {@link #scan(String, Scan)} that accepts
     * an AnyScan instance, which provides a fluent API for building Scan operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan anyScan = AnyScan.create()
     *         .addFamily("info")
     *         .withStartRow("user_")
     *         .withStopRow("user_zzz");
     *
     * try (Stream<Result> stream = executor.scan("users", anyScan)) {
     *     stream.limit(100).forEach(System.out::println);
     * }
     * }</pre>
     *
     * @param tableName the name of the HBase table to scan
     * @param anyScan the AnyScan operation defining the scan parameters; must not be {@code null}
     * @return a lazy stream of HBase Results from the scan operation
     * @throws IllegalArgumentException if {@code tableName} or {@code anyScan} is {@code null}
     * @see AnyScan
     * @see #scan(String, Scan)
     */
    public Stream<Result> scan(final String tableName, final AnyScan anyScan) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);

        N.checkArgNotNull(anyScan, cs.anyScan);

        return scan(tableName, anyScan.val());
    }

    /**
     * Performs a scan against the specified HBase table and returns a lazy {@link Stream}
     * of {@link Result}s.
     *
     * <p>The returned stream is deferred: the underlying {@link Table} and
     * {@link ResultScanner} are opened only when iteration begins, and both are closed
     * when the stream is closed (automatically once a terminal operation such as {@code toList()}
     * or {@code forEach(...)} completes, or by calling {@link Stream#close()} / exiting a
     * try-with-resources block; exhausting the stream's {@code iterator()} does not close it).</p>
     *
     * <p><strong>Resource ownership:</strong> the stream owns the table and scanner it
     * opens. Always consume scan streams inside a try-with-resources block, or call
     * {@link Stream#close()} explicitly, to avoid leaking the table connection.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Scan scan = new Scan();
     * scan.addFamily(Bytes.toBytes("info"));
     * scan.withStartRow(Bytes.toBytes("user_"));
     * scan.withStopRow(Bytes.toBytes("user_zzz"));
     *
     * try (Stream<Result> stream = executor.scan("users", scan)) {
     *     stream.limit(100)
     *           .filter(result -> !result.isEmpty())
     *           .forEach(System.out::println);
     * }
     * }</pre>
     *
     * <p>Table and scanner acquisition is deferred until the stream is consumed, so {@code tableName}
     * is not validated eagerly: an empty or malformed table name surfaces as
     * {@link IllegalArgumentException} from the first terminal operation. Failures opening
     * either resource then propagate as {@link UncheckedIOException}; scanner iteration may
     * propagate HBase's runtime wrappers for read failures.</p>
     *
     * @param tableName the name of the HBase table to scan
     * @param scan the Scan operation defining the scan parameters
     * @return a lazy, closable {@link Stream} of HBase {@link Result}s
     * @throws IllegalArgumentException if {@code tableName} or {@code scan} is {@code null}
     * @see Scan
     * @see Result
     * @see Stream
     */
    public Stream<Result> scan(final String tableName, final Scan scan) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(scan, cs.scan);

        // WHY custom ObjIteratorEx with `closed` guard instead of ObjIteratorEx.defer(Supplier): if the returned Stream is
        // closed before consumption, a later call on a previously obtained iterator must not open a Table/ResultScanner that
        // no remaining close handler will close.
        final ObjIteratorEx<Result> lazyIter = new ObjIteratorEx<>() {
            private Table table;
            private ResultScanner resultScanner;
            private Iterator<Result> iter;
            private boolean closed;

            private Iterator<Result> ensureIterator() throws IllegalArgumentException, UncheckedIOException {
                if (closed) {
                    return N.emptyIterator();
                }

                if (iter == null) {
                    final Table acquiredTable = getTable(tableName);
                    ResultScanner acquiredScanner = null;

                    try {
                        acquiredScanner = acquiredTable.getScanner(scan);
                        iter = acquiredScanner.iterator();
                        table = acquiredTable;
                        resultScanner = acquiredScanner;
                    } catch (final IOException e) {
                        throw new UncheckedIOException(e);
                    } finally {
                        if (iter == null) {
                            try {
                                IOUtil.closeQuietly(acquiredScanner);
                            } finally {
                                IOUtil.closeQuietly(acquiredTable);
                            }
                        }
                    }
                }

                return iter;
            }

            @Override
            public boolean hasNext() throws RuntimeException {
                return ensureIterator().hasNext();
            }

            @Override
            public Result next() throws RuntimeException {
                return ensureIterator().next();
            }

            @Override
            public void closeResource() {
                if (!closed) {
                    closed = true;
                    iter = N.emptyIterator();

                    try {
                        IOUtil.closeQuietly(resultScanner);
                    } finally {
                        resultScanner = null;

                        try {
                            IOUtil.closeQuietly(table);
                        } finally {
                            table = null;
                        }
                    }
                }
            }
        };

        return Stream.of(lazyIter).onClose(lazyIter::closeResource);
    }

    /**
     * Scans a column family and converts results to the specified target type.
     *
     * <p>This method combines scanning with automatic type conversion, returning a stream
     * of typed objects instead of raw Results.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (Stream<User> users = executor.scan("users", "info", User.class)) {
     *     users.forEach(System.out::println);
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param family the name of the column family to scan; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a lazy stream of converted objects
     * @throws IllegalArgumentException if {@code tableName} or {@code targetType} is {@code null}
     * @see #scan(String, String)
     */
    public <T> Stream<T> scan(final String tableName, final String family, final Class<T> targetType) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(targetType, cs.targetType);

        //noinspection resource
        return mapResults(scan(tableName, family), targetType);
    }

    /**
     * Scans a specific column and converts results to the specified target type.
     *
     * <p>This method scans only the specified column (family:qualifier) and converts
     * each result to the target type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (Stream<String> emails = executor.scan("users", "info", "email", String.class)) {
     *     List<String> all = emails.toList();
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param family the name of the column family; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
     * @param qualifier the column qualifier
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a lazy stream of converted objects
     * @throws IllegalArgumentException if {@code tableName} or {@code targetType} is {@code null}
     * @see #scan(String, String, String)
     */
    public <T> Stream<T> scan(final String tableName, final String family, final String qualifier, final Class<T> targetType) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(targetType, cs.targetType);

        //noinspection resource
        return mapResults(scan(tableName, family, qualifier), targetType);
    }

    /**
     * Scans a column family (byte array) and converts results to the specified target type.
     *
     * <p>This is the byte array version of {@link #scan(String, String, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (Stream<User> users = executor.scan("users", Bytes.toBytes("info"), User.class)) {
     *     long count = users.count();
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param family the column family as a byte array; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a lazy stream of converted objects
     * @throws IllegalArgumentException if {@code tableName} or {@code targetType} is {@code null}
     * @see #scan(String, byte[])
     */
    public <T> Stream<T> scan(final String tableName, final byte[] family, final Class<T> targetType) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(targetType, cs.targetType);

        //noinspection resource
        return mapResults(scan(tableName, family), targetType);
    }

    /**
     * Scans a specific column (byte arrays) and converts results to the specified target type.
     *
     * <p>This is the byte array version of {@link #scan(String, String, String, Class)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * try (Stream<String> emails = executor.scan("users",
     *         Bytes.toBytes("info"), Bytes.toBytes("email"), String.class)) {
     *     List<String> all = emails.toList();
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param family the column family as a byte array; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
     * @param qualifier the column qualifier as a byte array
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a lazy stream of converted objects
     * @throws IllegalArgumentException if {@code tableName} or {@code targetType} is {@code null}
     * @see #scan(String, byte[], byte[])
     */
    public <T> Stream<T> scan(final String tableName, final byte[] family, final byte[] qualifier, final Class<T> targetType) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(targetType, cs.targetType);

        //noinspection resource
        return mapResults(scan(tableName, family, qualifier), targetType);
    }

    /**
     * Scans using AnyScan specification and converts results to the specified target type.
     *
     * <p>This method combines the fluent AnyScan API with automatic type conversion. Empty
     * results, including cursor-only progress notifications, are omitted. If partial results or
     * batching are enabled on the wrapped scan, each partial {@link Result} is converted
     * independently; use {@link #scan(String, AnyScan)} and assemble complete results first when
     * one complete entity per row is required.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan anyScan = AnyScan.create().withStartRow("user_a").withStopRow("user_z");
     *
     * try (Stream<User> users = executor.scan("users", anyScan, User.class)) {
     *     List<User> page = users.limit(100).toList();
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param anyScan the AnyScan operation defining the scan parameters; must not be {@code null}
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a lazy stream of converted objects
     * @throws IllegalArgumentException if {@code tableName}, {@code anyScan} or {@code targetType} is {@code null}
     * @see AnyScan
     * @see #scan(String, AnyScan)
     */
    public <T> Stream<T> scan(final String tableName, final AnyScan anyScan, final Class<T> targetType) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(anyScan, cs.anyScan);
        N.checkArgNotNull(targetType, cs.targetType);

        //noinspection resource
        return mapResults(scan(tableName, anyScan), targetType);
    }

    /**
     * Scans using a Scan operation and converts results to the specified target type.
     *
     * <p>This method combines scanning with automatic type conversion, providing a stream
     * of typed objects that can be processed using stream operations. Empty results, including
     * cursor-only progress notifications requested through
     * {@link Scan#setNeedCursorResult(boolean)}, are omitted; use the raw
     * {@link #scan(String, Scan)} overload when cursor updates are needed. Partial results and
     * per-row batches are converted independently rather than combined, so callers requiring one
     * complete entity per row should assemble complete results before conversion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Scan scan = new Scan();
     * scan.withStartRow(Bytes.toBytes("user_a"));
     * scan.withStopRow(Bytes.toBytes("user_z"));
     *
     * try (Stream<User> users = executor.scan("users", scan, User.class)) {
     *     List<User> page = users.limit(100).toList();
     * }
     * }</pre>
     *
     * @param <T> the target type for conversion
     * @param tableName the name of the HBase table to scan
     * @param scan the Scan operation defining the scan parameters; must not be {@code null}
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a lazy stream of converted objects
     * @throws IllegalArgumentException if {@code tableName}, {@code scan} or {@code targetType} is {@code null}
     * @see Scan
     * @see #scan(String, Scan)
     */
    public <T> Stream<T> scan(final String tableName, final Scan scan, final Class<T> targetType) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        N.checkArgNotNull(scan, cs.scan);
        N.checkArgNotNull(targetType, cs.targetType);

        //noinspection resource
        return mapResults(scan(tableName, scan), targetType);
    }

    /**
     * Stores data in HBase using the specified Put operation.
     *
     * <p>This method executes a single Put operation to store data in the specified table.
     * The Put operation can contain multiple column families and qualifiers with their values.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Put put = new Put(Bytes.toBytes("user123"));
     * put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("John Doe"));
     * put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("email"), Bytes.toBytes("john@example.com"));
     * executor.put("users", put);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param put the Put operation containing the data to store; must not be {@code null}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code put} is {@code null}; also if HBase rejects an empty mutation or a cell exceeds the configured maximum KeyValue size
     * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
     * @see Put
     */
    public void put(final String tableName, final Put put) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(put, cs.put);

        put(hbaseTableName, tableName, put);
    }

    private void put(final TableName hbaseTableName, final String tableName, final Put put) throws UncheckedIOException {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            table.put(put);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Stores multiple rows of data in HBase using a batch of Put operations.
     *
     * <p>This method submits multiple Put operations in one client batch call, which is more
     * efficient than invoking this executor once per put. The HBase client may partition that
     * batch into multiple server requests based on region placement. An empty list is a no-op and
     * does not acquire a table handle.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Put> puts = new ArrayList<>();
     * puts.add(new Put(Bytes.toBytes("user123"))
     *     .addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("John")));
     * puts.add(new Put(Bytes.toBytes("user456"))
     *     .addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("Jane")));
     * executor.put("users", puts);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param puts the list of Put operations to execute; must not be {@code null}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code puts} is {@code null}; also if HBase rejects an empty mutation or a cell exceeds the configured maximum KeyValue size
     * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
     * @throws NullPointerException if the HBase client dereferences a null operation in {@code puts}
     * @see Put
     */
    public void put(final String tableName, final List<Put> puts) throws IllegalArgumentException, UncheckedIOException, NullPointerException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(puts, cs.puts);

        put(hbaseTableName, tableName, puts);
    }

    private void put(final TableName hbaseTableName, final String tableName, final List<Put> puts) throws UncheckedIOException {
        if (puts.isEmpty()) {
            return;
        }

        final Table table = getTable(hbaseTableName, tableName);

        try {
            table.put(puts);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Stores data in HBase using an AnyPut operation.
     *
     * <p>This is a convenience wrapper around {@link #put(String, Put)} that accepts
     * an AnyPut instance, which provides a fluent API for building Put operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.put("users", AnyPut.of("user123")
     *         .addColumn("info", "name", "John Doe")
     *         .addColumn("info", "email", "john@example.com"));   // void; row stored after the call
     *
     * // An AnyPut created from an entity maps its @Id field to the row key
     * executor.put("users", AnyPut.create(user));   // void
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param anyPut the AnyPut operation containing the data to store; must not be {@code null}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyPut} is {@code null}; also if HBase rejects a mutation with no cells or a cell exceeds the configured maximum KeyValue
     *         size
     * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
     * @see AnyPut
     * @see #put(String, Put)
     */
    public void put(final String tableName, final AnyPut anyPut) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(anyPut, cs.anyPut);

        put(hbaseTableName, tableName, anyPut.val());
    }

    /**
     * Stores multiple rows of data in HBase using a collection of AnyPut operations.
     *
     * <p>This is a convenience wrapper around {@link #put(String, List)} that accepts
     * a collection of AnyPut instances for batch storage.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.put("users", N.asList(
     *         AnyPut.of("user123").addColumn("info", "name", "John"),
     *         AnyPut.of("user456").addColumn("info", "name", "Jane")));   // void; both rows stored
     *
     * // An empty collection is a no-op
     * executor.put("users", N.<AnyPut> emptyList());   // void; nothing written
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param anyPuts the collection of AnyPut operations to execute; must not be {@code null} and
     *        must not contain {@code null} elements
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyPuts} is {@code null} or contains a {@code null} element; also if HBase rejects a mutation with no cells or a cell
     *         exceeds the configured maximum KeyValue size
     * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
     * @see AnyPut
     * @see #put(String, List)
     */
    public void put(final String tableName, final Collection<AnyPut> anyPuts) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(anyPuts, cs.anyPuts);

        put(hbaseTableName, tableName, AnyPut.toPut(anyPuts));
    }

    // There is no too much benefit to add method for "Object rowKey"
    // And it may cause error because the "Object" is ambiguous to any type.
    /**
     * Deletes the row identified by {@code rowKey}.
     *
     * <p>Package-private convenience overload delegating to {@link #delete(String, AnyDelete)};
     * {@code rowKey} is converted to bytes via {@link #toRowKeyBytes(Object)}.</p>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key of the row to delete
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)}) or an
     *         empty value wrapper such as {@code Optional.empty()} (which has no byte representation), or its byte representation is empty
     *         or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
     */
    void delete(final String tableName, final Object rowKey) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        delete(hbaseTableName, tableName, new Delete(toNonNullRowKeyBytes(rowKey)));
    }

    /**
     * Deletes data from HBase using the specified Delete operation.
     *
     * <p>This method executes a single Delete operation to remove data from the specified table.
     * The Delete operation can target entire rows, specific column families, or individual columns.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Delete entire row
     * Delete delete = new Delete(Bytes.toBytes("user123"));
     * executor.delete("users", delete);
     *
     * // Delete specific column
     * Delete deleteColumn = new Delete(Bytes.toBytes("user123"));
     * deleteColumn.addColumn(Bytes.toBytes("info"), Bytes.toBytes("email"));
     * executor.delete("users", deleteColumn);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param delete the Delete operation specifying what data to remove; must not be {@code null}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code delete} is {@code null}
     * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
     * @see Delete
     */
    public void delete(final String tableName, final Delete delete) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(delete, cs.delete);

        delete(hbaseTableName, tableName, delete);
    }

    private void delete(final TableName hbaseTableName, final String tableName, final Delete delete) throws UncheckedIOException {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            table.delete(delete);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Deletes multiple rows or cells from HBase using a batch of Delete operations.
     *
     * <p>This method submits multiple Delete operations in one client batch call, which is more
     * efficient than invoking this executor once per delete. The HBase client may partition that
     * batch into multiple server requests based on region placement. An empty list is a no-op and
     * does not acquire a table handle.</p>
     *
     * <p>{@code deletes} is passed to {@link Table#delete(List)} as-is, and the HBase client
     * <em>modifies</em> it: every successfully applied delete is removed, so afterwards (also when
     * this method fails) the list holds only the deletes that were not applied. Pass a modifiable
     * list such as an {@link ArrayList}; with an unmodifiable list ({@code Arrays.asList(...)},
     * {@code List.of(...)}, {@code N.asList(...)}) the deletes are applied and then
     * {@link UnsupportedOperationException} is thrown.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Delete> deletes = new ArrayList<>();
     * deletes.add(new Delete(Bytes.toBytes("user123")));
     * deletes.add(new Delete(Bytes.toBytes("user456")));
     * executor.delete("users", deletes);   // void; on return, deletes is empty (every delete was applied)
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param deletes the modifiable list of Delete operations to execute; must not be {@code null}. Successfully
     *        applied deletes are removed from it by the HBase client
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code deletes} is {@code null}
     * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
     * @throws NullPointerException if the HBase client dereferences a null operation in {@code deletes}
     * @throws UnsupportedOperationException if HBase tries to remove successful deletions from a list that does not support removal
     * @see Delete
     */
    public void delete(final String tableName, final List<Delete> deletes)
            throws IllegalArgumentException, UncheckedIOException, NullPointerException, UnsupportedOperationException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(deletes, cs.deletes);

        delete(hbaseTableName, tableName, deletes);
    }

    private void delete(final TableName hbaseTableName, final String tableName, final List<Delete> deletes) throws UncheckedIOException {
        if (deletes.isEmpty()) {
            return;
        }

        final Table table = getTable(hbaseTableName, tableName);

        try {
            table.delete(deletes);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Deletes data from HBase using an AnyDelete operation.
     *
     * <p>This is a convenience wrapper around {@link #delete(String, Delete)} that accepts
     * an AnyDelete instance, which provides a fluent API for building Delete operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Delete the entire row
     * executor.delete("users", AnyDelete.of("user123"));   // void
     *
     * // Delete a single column only
     * executor.delete("users", AnyDelete.of("user123").addColumn("info", "email"));   // void
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param anyDelete the AnyDelete operation specifying what data to remove; must not be {@code null}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyDelete} is {@code null}
     * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
     * @see AnyDelete
     * @see #delete(String, Delete)
     */
    public void delete(final String tableName, final AnyDelete anyDelete) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(anyDelete, cs.anyDelete);

        delete(hbaseTableName, tableName, anyDelete.val());
    }

    /**
     * Deletes multiple rows or cells from HBase using a collection of AnyDelete operations.
     *
     * <p>This is a convenience wrapper around {@link #delete(String, List)} that accepts
     * a collection of AnyDelete instances for batch deletion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.delete("users", N.asList(
     *         AnyDelete.of("user123"), AnyDelete.of("user456")));   // void; both rows deleted
     *
     * // An empty collection is a no-op
     * executor.delete("users", N.<AnyDelete> emptyList());   // void; nothing deleted
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param anyDeletes the collection of AnyDelete operations to execute; must not be {@code null}
     *        and must not contain {@code null} elements
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyDeletes} is {@code null} or contains a {@code null} element
     * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
     * @see AnyDelete
     * @see #delete(String, List)
     */
    public void delete(final String tableName, final Collection<AnyDelete> anyDeletes) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        delete(hbaseTableName, tableName, AnyDelete.toDelete(anyDeletes));
    }

    /**
     * Performs multiple mutations atomically on a single row using an AnyRowMutations operation.
     *
     * <p>This is a convenience wrapper around {@link #mutateRow(String, RowMutations)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyRowMutations rm = AnyRowMutations.of("user123")
     *         .add(new Put(Bytes.toBytes("user123"))
     *                 .addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("John")))
     *         .add(new Delete(Bytes.toBytes("user123"))
     *                 .addColumns(Bytes.toBytes("temp"), Bytes.toBytes("old")));   // add(..) throws IOException
     *
     * executor.mutateRow("users", rm);   // void; all mutations applied atomically
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rm the AnyRowMutations containing the atomic mutations to perform; must not be {@code null}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rm} is {@code null}
     * @throws UncheckedIOException if acquiring the table or applying the row mutations fails with an {@link IOException}
     * @see AnyRowMutations
     * @see #mutateRow(String, RowMutations)
     */
    public void mutateRow(final String tableName, final AnyRowMutations rm) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(rm, cs.rm);

        mutateRow(hbaseTableName, tableName, rm.val());
    }

    /**
     * Performs multiple mutations atomically on a single row.
     *
     * <p>This method allows combining multiple Put and Delete operations on the same row
     * into a single atomic operation. All mutations either succeed together or fail together.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * RowMutations mutations = new RowMutations(Bytes.toBytes("user123"));
     * mutations.add(new Put(Bytes.toBytes("user123"))
     *     .addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("John")));
     * mutations.add(new Delete(Bytes.toBytes("user123"))
     *     .addColumn(Bytes.toBytes("temp"), Bytes.toBytes("old_data")));
     * executor.mutateRow("users", mutations);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rm the RowMutations containing the atomic mutations to perform; must not be {@code null}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rm} is {@code null}
     * @throws UncheckedIOException if acquiring the table or applying the row mutations fails with an {@link IOException}
     * @see RowMutations
     */
    public void mutateRow(final String tableName, final RowMutations rm) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(rm, cs.rm);

        mutateRow(hbaseTableName, tableName, rm);
    }

    private void mutateRow(final TableName hbaseTableName, final String tableName, final RowMutations rm) throws UncheckedIOException {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            table.mutateRow(rm);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Appends values to one or more columns within a single row using an AnyAppend operation.
     *
     * <p>This is a convenience wrapper around {@link #append(String, Append)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Result result = executor.append("users",
     *         AnyAppend.of("user123").addColumn("logs", "access", ",2023-10-15"));
     * // With the default return-results setting, result holds the post-append cell values.
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param append the AnyAppend operation specifying the values to append; must not be {@code null}
     * @return the post-append values when return-results is enabled; HBase may return
     *         {@code null} when {@link Append#setReturnResults(boolean)} is set to {@code false}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code append} is {@code null}; also if HBase rejects a mutation with no cells
     * @throws UncheckedIOException if acquiring the table or appending the cell values fails with an {@link IOException}
     * @see AnyAppend
     * @see #append(String, Append)
     */
    public Result append(final String tableName, final AnyAppend append) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(append, cs.append);

        return append(hbaseTableName, tableName, append.val());
    }

    /**
     * Appends values to one or more columns within a single row.
     *
     * <p>This operation atomically appends data to existing cell values. If the cell doesn't
     * exist, it's treated as an empty value. This is particularly useful for maintaining
     * lists or sequences in HBase cells.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Append append = new Append(Bytes.toBytes("user123"));
     * append.addColumn(Bytes.toBytes("logs"), Bytes.toBytes("access"),
     *     Bytes.toBytes(",2023-10-15"));
     * Result result = executor.append("users", append);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param append the Append operation specifying the values to append; must not be {@code null}
     * @return the post-append values when return-results is enabled; HBase may return
     *         {@code null} when {@link Append#setReturnResults(boolean)} is set to {@code false}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code append} is {@code null}; also if HBase rejects an empty mutation
     * @throws UncheckedIOException if acquiring the table or appending the cell values fails with an {@link IOException}
     * @see Append
     */
    public Result append(final String tableName, final Append append) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(append, cs.append);

        return append(hbaseTableName, tableName, append);
    }

    private Result append(final TableName hbaseTableName, final String tableName, final Append append) throws UncheckedIOException {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            return table.append(append);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Increments one or more column values within a single row using an AnyIncrement operation.
     *
     * <p>This is a convenience wrapper around {@link #increment(String, Increment)}. The cells must hold 8-byte long counters,
     * not the decimal text {@code put} writes for a number (see {@link #increment(String, Increment)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Result result = executor.increment("users",
     *         AnyIncrement.of("user123")
     *                 .addColumn("stats", "login_count", 1)
     *                 .addColumn("stats", "points", -5));   // negative amount decrements
     * // With the default return-results setting, result holds each post-increment value.
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param increment the AnyIncrement operation specifying the values to increment; must not be {@code null}
     * @return the post-increment values when return-results is enabled; callers that set
     *         {@link Increment#setReturnResults(boolean)} to {@code false} must not rely on returned values
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code increment} is {@code null}; also if HBase rejects a mutation with no cells
     * @throws UncheckedIOException if acquiring the table or incrementing the cell values fails with an {@link IOException}
     * @see AnyIncrement
     * @see #increment(String, Increment)
     */
    public Result increment(final String tableName, final AnyIncrement increment) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(increment, cs.increment);

        return increment(hbaseTableName, tableName, increment.val());
    }

    /**
     * Increments (or decrements) one or more column values within a single row.
     *
     * <p>This operation atomically increments numeric cell values. If the cell doesn't exist,
     * it's treated as zero before incrementing. Negative amounts can be used for decrementing.
     * A counter cell holds an 8-byte long ({@code Bytes.toBytes(long)}), not the decimal text that {@code put}
     * and entity mapping write for numbers, so a column written that way cannot be incremented, and a counter
     * is read with {@code Bytes.toLong}, not into a numeric entity property (see {@link AnyIncrement}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Increment increment = new Increment(Bytes.toBytes("user123"));
     * increment.addColumn(Bytes.toBytes("stats"), Bytes.toBytes("login_count"), 1);
     * increment.addColumn(Bytes.toBytes("stats"), Bytes.toBytes("points"), 100);
     * Result result = executor.increment("users", increment);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param increment the Increment operation specifying the values to increment; must not be {@code null}
     * @return the post-increment values when return-results is enabled; callers that set
     *         {@link Increment#setReturnResults(boolean)} to {@code false} must not rely on returned values
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code increment} is {@code null}; also if HBase rejects an empty mutation
     * @throws UncheckedIOException if acquiring the table or incrementing the cell values fails with an {@link IOException}
     * @see Increment
     */
    public Result increment(final String tableName, final Increment increment) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(increment, cs.increment);

        return increment(hbaseTableName, tableName, increment);
    }

    private Result increment(final TableName hbaseTableName, final String tableName, final Increment increment) throws UncheckedIOException {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            return table.increment(increment);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Atomically increments a single column's numeric value and returns the post-increment value.
     *
     * <p>{@code rowKey} is converted to bytes via {@link #toRowKeyBytes(Object)} (so it may be
     * any of the types accepted by that helper); {@code family} and {@code qualifier} are
     * encoded via {@link #toFamilyQualifierBytes(String)}. If the cell does not
     * exist it is treated as zero before incrementing. {@code amount} may be negative to
     * decrement. The cell must hold an 8-byte long counter, not the decimal text {@code put} writes
     * for a number (see {@link #increment(String, Increment)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long newValue = executor.incrementColumnValue(
     *     "users", "user123", "stats", "login_count", 1);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key (converted to bytes via {@link #toRowKeyBytes(Object)})
     * @param family the column family name (converted to bytes via {@link #toFamilyQualifierBytes(String)})
     * @param qualifier the column qualifier name (converted to bytes via {@link #toFamilyQualifierBytes(String)})
     * @param amount the amount to add (negative values decrement)
     * @return the value of the column after the increment
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rowKey} is an HBase operation or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)})
     * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}, including when HBase
     *         rejects a null row key or family
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    public long incrementColumnValue(final String tableName, final Object rowKey, final String family, final String qualifier, final long amount)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return incrementColumnValue(hbaseTableName, tableName, rowKey, toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier), amount);
    }

    /**
     * Atomically increments a single column's numeric value with the specified
     * {@link Durability} guarantee.
     *
     * <p>{@code rowKey}, {@code family}, and {@code qualifier} are converted to bytes as
     * documented on {@link #incrementColumnValue(String, Object, String, String, long)}. The cell must hold an 8-byte long
     * counter, not the decimal text {@code put} writes for a number (see {@link #increment(String, Increment)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long newValue = executor.incrementColumnValue(
     *         "users", "user123", "stats", "login_count", 1, Durability.SKIP_WAL);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key (converted via {@link #toRowKeyBytes(Object)})
     * @param family the column family name (converted via {@link #toFamilyQualifierBytes(String)})
     * @param qualifier the column qualifier name (converted via {@link #toFamilyQualifierBytes(String)})
     * @param amount the amount to add (negative values decrement)
     * @param durability the durability level to use for the WAL write
     * @return the value of the column after the increment
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rowKey} is an HBase operation or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)})
     * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}, including when HBase
     *         rejects a null row key or family
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see Durability
     */
    public long incrementColumnValue(final String tableName, final Object rowKey, final String family, final String qualifier, final long amount,
            final Durability durability) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return incrementColumnValue(hbaseTableName, tableName, rowKey, toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier), amount, durability);
    }

    /**
     * Byte-array variant of {@link #incrementColumnValue(String, Object, String, String, long)}.
     *
     * <p>{@code family} and {@code qualifier} are passed through to HBase unchanged;
     * {@code rowKey} is still converted via {@link #toRowKeyBytes(Object)}. The cell must hold an 8-byte long counter, not
     * the decimal text {@code put} writes for a number (see {@link #increment(String, Increment)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long newValue = executor.incrementColumnValue(
     *         "users", "user123", Bytes.toBytes("stats"), Bytes.toBytes("login_count"), 1);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key (converted via {@link #toRowKeyBytes(Object)})
     * @param family the column family bytes (used as-is)
     * @param qualifier the column qualifier bytes (used as-is)
     * @param amount the amount to add (negative values decrement)
     * @return the value of the column after the increment
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rowKey} is an HBase operation or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)})
     * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}, including when HBase
     *         rejects a null row key or family
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    public long incrementColumnValue(final String tableName, final Object rowKey, final byte[] family, final byte[] qualifier, final long amount)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return incrementColumnValue(hbaseTableName, tableName, rowKey, family, qualifier, amount);
    }

    private long incrementColumnValue(final TableName hbaseTableName, final String tableName, final Object rowKey, final byte[] family, final byte[] qualifier,
            final long amount) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            return table.incrementColumnValue(toRowKeyBytes(rowKey), family, qualifier, amount);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Byte-array variant of
     * {@link #incrementColumnValue(String, Object, String, String, long, Durability)}.
     *
     * <p>{@code family} and {@code qualifier} are passed through to HBase unchanged;
     * {@code rowKey} is still converted via {@link #toRowKeyBytes(Object)}. The cell must hold an 8-byte long counter, not
     * the decimal text {@code put} writes for a number (see {@link #increment(String, Increment)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long newValue = executor.incrementColumnValue(
     *         "users", "user123", Bytes.toBytes("stats"), Bytes.toBytes("login_count"),
     *         1, Durability.SKIP_WAL);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key (converted via {@link #toRowKeyBytes(Object)})
     * @param family the column family bytes (used as-is)
     * @param qualifier the column qualifier bytes (used as-is)
     * @param amount the amount to add (negative values decrement)
     * @param durability the durability level to use for the WAL write
     * @return the value of the column after the increment
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rowKey} is an HBase operation or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)})
     * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}, including when HBase
     *         rejects a null row key or family
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see Durability
     */
    public long incrementColumnValue(final String tableName, final Object rowKey, final byte[] family, final byte[] qualifier, final long amount,
            final Durability durability) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return incrementColumnValue(hbaseTableName, tableName, rowKey, family, qualifier, amount, durability);
    }

    private long incrementColumnValue(final TableName hbaseTableName, final String tableName, final Object rowKey, final byte[] family, final byte[] qualifier,
            final long amount, final Durability durability) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            return table.incrementColumnValue(toRowKeyBytes(rowKey), family, qualifier, amount, durability);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Returns a {@link CoprocessorRpcChannel} for the region hosting {@code rowKey}.
     *
     * <p>The channel is created by a short-lived {@link Table} that is closed before this
     * method returns; the returned channel itself drives subsequent RPCs through the
     * shared {@link Connection}, so the closed table does not affect channel usage.</p>
     *
     * <p>{@code rowKey} is converted to bytes via {@link #toRowKeyBytes(Object)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CoprocessorRpcChannel channel = executor.coprocessorService("users", "user123");
     * MyService.BlockingInterface service = MyService.newBlockingStub(channel);
     * MyResponse response = service.myMethod(null, request);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key identifying the target region (converted via {@link #toRowKeyBytes(Object)})
     * @return a CoprocessorRpcChannel pointed at the region hosting {@code rowKey}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rowKey} is an HBase operation or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)})
     * @throws UncheckedIOException if acquiring the table fails with an {@link IOException}
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see CoprocessorRpcChannel
     */
    public CoprocessorRpcChannel coprocessorService(final String tableName, final Object rowKey)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        // The returned CoprocessorRpcChannel uses the underlying Connection (not the Table)
        // for region lookup and RPC, so the Table can be safely closed before returning the channel.
        // Without this close, every call leaks one Table (and its associated thread-local state).
        final Table table = getTable(hbaseTableName, tableName);

        try {
            return table.coprocessorService(toRowKeyBytes(rowKey));
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Invokes a coprocessor {@link Service} on every region from the region containing
     * {@code startRowKey} through the region containing {@code endRowKey}, inclusive, and
     * returns the per-region results.
     *
     * <p>{@code startRowKey} and {@code endRowKey} are converted to bytes via
     * {@link #toRowKeyBytes(Object)}. The underlying {@link Table} is closed in a
     * {@code finally} block.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<byte[], Long> rowCounts = executor.coprocessorService(
     *         "users", MyService.class, "user_a", "user_z",
     *         instance -> instance.countRows());
     * // one entry per selected region from user_a through user_z, inclusive; key = region name bytes
     * }</pre>
     *
     * @param <T> the service type
     * @param <R> the result type produced by {@code callable}
     * @param tableName the name of the HBase table
     * @param service the service interface class
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param callable the per-region callable to execute
     * @return a map from region name bytes to the result returned by {@code callable} for that region
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code callable} is {@code null}, or {@code startRowKey} or {@code endRowKey} is an HBase operation or {@code Any*}
     *         wrapper (see {@link #toRowKeyBytes(Object)})
     * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
     * @throws RuntimeException if converting a row-range boundary to bytes fails, or the coprocessor invocation throws a
     *         non-{@link IOException}, non-{@link Error} throwable (wrapped via
     *         {@code ExceptionUtil.toRuntimeException})
     * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
     * @see Service
     * @see Batch.Call
     */
    public <T extends Service, R> Map<byte[], R> coprocessorService(final String tableName, final Class<T> service, final Object startRowKey,
            final Object endRowKey, final Batch.Call<T, R> callable) throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(callable, cs.callable);

        final Table table = getTable(hbaseTableName, tableName);

        try {
            return table.coprocessorService(service, toRowKeyBytes(startRowKey), toRowKeyBytes(endRowKey), callable);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } catch (final Throwable e) {
            // Don't mask JVM errors: rethrow an Error unchanged rather than wrapping it in a RuntimeException.
            if (e instanceof Error error) {
                throw error;
            }

            throw ExceptionUtil.toRuntimeException(e, true);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Invokes a coprocessor {@link Service} on every region from the region containing
     * {@code startRowKey} through the region containing {@code endRowKey}, inclusive,
     * delivering each per-region result to {@code callback} as it becomes available.
     *
     * <p>{@code startRowKey} and {@code endRowKey} are converted to bytes via
     * {@link #toRowKeyBytes(Object)}. The underlying {@link Table} is closed in a
     * {@code finally} block.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.coprocessorService(
     *         "users", MyService.class, "user_a", "user_z",
     *         instance -> instance.countRows(),
     *         (region, row, count) -> total.addAndGet(count));   // callback runs per region as results arrive
     * }</pre>
     *
     * @param <T> the service type
     * @param <R> the result type produced by {@code callable}
     * @param tableName the name of the HBase table
     * @param service the service interface class
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param callable the per-region callable to execute
     * @param callback the callback that receives each region's result
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code callable} or {@code callback} is {@code null}, or {@code startRowKey} or {@code endRowKey} is an HBase operation
     *         or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)})
     * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
     * @throws Exception if converting a row-range boundary to bytes or invoking the coprocessor throws a non-{@link IOException},
     *         non-{@link Error} throwable: it is rethrown as-is if it is already an
     *         {@link Exception}, otherwise wrapped in a new {@link Exception} (an {@link Error} is always rethrown unchanged)
     * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
     * @see Service
     * @see Batch.Call
     * @see Batch.Callback
     */
    public <T extends Service, R> void coprocessorService(final String tableName, final Class<T> service, final Object startRowKey, final Object endRowKey,
            final Batch.Call<T, R> callable, final Batch.Callback<R> callback) throws IllegalArgumentException, UncheckedIOException, Exception, Error {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(callable, cs.callable);
        N.checkArgNotNull(callback, cs.callback);

        final Table table = getTable(hbaseTableName, tableName);

        try {
            table.coprocessorService(service, toRowKeyBytes(startRowKey), toRowKeyBytes(endRowKey), callable, callback);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } catch (final Throwable e) {
            // Don't mask JVM errors or downgrade unchecked exceptions by wrapping them in a checked Exception.
            if (e instanceof Error error) {
                throw error;
            }

            throw e instanceof Exception exception ? exception : new Exception(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Executes a batch coprocessor service call against a range of rows and returns results.
     *
     * <p>This method invokes a coprocessor method on all regions that span the specified
     * row range using Protocol Buffers for serialization. Results from each region are
     * collected and returned.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<byte[], MyResponse> responses = executor.batchCoprocessorService(
     *         "users",
     *         MyService.getDescriptor().findMethodByName("count"),
     *         MyRequest.getDefaultInstance(),
     *         "user_a", "user_z",
     *         MyResponse.getDefaultInstance());
     * // one entry per selected region from user_a through user_z, inclusive; key = region name bytes
     * }</pre>
     *
     * @param <R> the response message type
     * @param tableName the name of the HBase table
     * @param methodDescriptor the Protocol Buffers method descriptor
     * @param request the Protocol Buffers request message
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param responsePrototype the prototype for the response message
     * @return a map of region names (byte arrays) to their corresponding response messages
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code startRowKey} or {@code endRowKey} is an HBase operation or {@code Any*} wrapper (see {@link #toRowKeyBytes(Object)})
     * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
     * @throws Exception if converting a row-range boundary to bytes or invoking the coprocessor throws a throwable other than
     *         {@link IOException} or {@link Error}: it is rethrown as-is if it is
     *         already an {@link Exception}, otherwise wrapped in a new {@link Exception} (an {@link Error} is always rethrown unchanged)
     * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
     * @see Message
     * @see Descriptors.MethodDescriptor
     */
    public <R extends Message> Map<byte[], R> batchCoprocessorService(final String tableName, final Descriptors.MethodDescriptor methodDescriptor,
            final Message request, final Object startRowKey, final Object endRowKey, final R responsePrototype)
            throws IllegalArgumentException, UncheckedIOException, Exception, Error {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        final Table table = getTable(hbaseTableName, tableName);

        try {
            return table.batchCoprocessorService(methodDescriptor, request, toRowKeyBytes(startRowKey), toRowKeyBytes(endRowKey), responsePrototype);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } catch (final Throwable e) {
            // Don't mask JVM errors or downgrade unchecked exceptions by wrapping them in a checked Exception.
            if (e instanceof Error error) {
                throw error;
            }

            throw e instanceof Exception exception ? exception : new Exception(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Executes a batch coprocessor service call against a range of rows with a callback for results.
     *
     * <p>This method invokes a coprocessor method on all regions that span the specified
     * row range using Protocol Buffers, invoking the callback with each region's result
     * as it becomes available.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * executor.batchCoprocessorService(
     *         "users",
     *         MyService.getDescriptor().findMethodByName("count"),
     *         MyRequest.getDefaultInstance(),
     *         "user_a", "user_z",
     *         MyResponse.getDefaultInstance(),
     *         (region, row, response) -> total.addAndGet(response.getCount()));   // callback runs per region
     * }</pre>
     *
     * @param <R> the response message type
     * @param tableName the name of the HBase table
     * @param methodDescriptor the Protocol Buffers method descriptor
     * @param request the Protocol Buffers request message
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param responsePrototype the prototype for the response message
     * @param callback the callback to receive response messages from each region
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code callback} is {@code null}, or {@code startRowKey} or {@code endRowKey} is an HBase operation or {@code Any*}
     *         wrapper (see {@link #toRowKeyBytes(Object)})
     * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
     * @throws Exception if converting a row-range boundary to bytes or invoking the coprocessor throws a throwable other than
     *         {@link IOException} or {@link Error}: it is rethrown as-is if it is
     *         already an {@link Exception}, otherwise wrapped in a new {@link Exception} (an {@link Error} is always rethrown unchanged)
     * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
     * @see Message
     * @see Descriptors.MethodDescriptor
     * @see Batch.Callback
     */
    public <R extends Message> void batchCoprocessorService(final String tableName, final Descriptors.MethodDescriptor methodDescriptor, final Message request,
            final Object startRowKey, final Object endRowKey, final R responsePrototype, final Batch.Callback<R> callback)
            throws IllegalArgumentException, UncheckedIOException, Exception, Error {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(callback, cs.callback);

        final Table table = getTable(hbaseTableName, tableName);

        try {
            table.batchCoprocessorService(methodDescriptor, request, toRowKeyBytes(startRowKey), toRowKeyBytes(endRowKey), responsePrototype, callback);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } catch (final Throwable e) {
            // Don't mask JVM errors or downgrade unchecked exceptions by wrapping them in a checked Exception.
            if (e instanceof Error error) {
                throw error;
            }

            throw e instanceof Exception exception ? exception : new Exception(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Converts a column-family or qualifier string to a fresh UTF-8 byte array.
     *
     * <p>A new array is returned on each invocation because HBase operations retain the supplied
     * family and qualifier arrays and expose them through live maps. Sharing a cached array would
     * allow mutation of one operation's family map to corrupt unrelated operations created later.
     * Returns {@code null} for a {@code null} input.</p>
     *
     * @param str the family or qualifier name to encode; may be {@code null}
     * @return the UTF-8 bytes for {@code str}, or {@code null} if {@code str} is {@code null}
     */
    static byte[] toFamilyQualifierBytes(final String str) {
        return str == null ? null : Bytes.toBytes(str);
    }

    /**
     * Converts an arbitrary row-key value to its HBase byte representation.
     *
     * <p>A row key is converted to its raw bytes and never escaped or decoded as legacy text: a wrapped {@code byte[]} or
     * {@code ByteBuffer} (in a present {@code java.util.Optional}, {@code u.Optional}, {@code u.Nullable} or {@link Holder},
     * also nested) yields the held bytes, so a wrapped EMPTY one yields an empty array, which is treated exactly like a bare empty
     * {@code byte[]} (HBase has no empty row key): every operation that builds a {@code Get}, {@code Put}, {@code Delete},
     * {@code Increment}, {@code Append} or {@code RowMutations} rejects it with {@link IllegalArgumentException},
     * {@code incrementColumnValue} and the coprocessor row arguments pass it to the HBase client unchanged, and a scan bound
     * or row prefix treats it as unbounded. It is not the row {@code "[]"}.</p>
     *
     * <p>Converts like {@link #toRawBytes(Object)}, except that an HBase operation ({@link Operation} or {@link Row},
     * such as a {@link Get}, {@link Put}, {@link Delete}, {@link Scan} or {@link RowMutations}) or an {@code Any*} wrapper
     * ({@code AnyGet}, {@code AnyPut}, {@code AnyScan}, {@code AnyRowMutations} and the like) is rejected: it is not a
     * row-key value. So is one that a present value wrapper ({@code java.util.Optional}, {@code u.Optional},
     * {@code u.Nullable} or {@link Holder}, also nested) holds, since a wrapper converts as the value it holds. Every
     * {@code Object} row key of this package goes through this helper (the {@code Any*.of(Object...)} factories, the
     * {@code AnyScan} row bounds and prefixes, and this executor's {@code incrementColumnValue} and coprocessor row
     * arguments).</p>
     *
     * @param rowKey the row key value; may be {@code null}
     * @return the bytes for the row key, or {@code null} if {@code rowKey} is {@code null}, an empty value wrapper
     *         (see {@link #isEmptyValueWrapper(Object)}) or a present wrapper holding, possibly through further wrappers, an
     *         empty one (such as {@code Optional.of(Optional.empty())})
     * @throws IllegalArgumentException if {@code rowKey} is, or is a present value wrapper holding, an HBase operation or an
     *         {@code Any*} wrapper
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #toRawBytes(Object)
     */
    static byte[] toRowKeyBytes(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        // WHY: an operation passed where a row key is expected (AnyGet.of((Object) anyGet), AnyDelete.of(anyDelete) as an
        // attempted copy, a Get typed as Object) fell through to N.stringOf, whose bean JSON ({"priority": -1, ...}) does not
        // even contain the operation's row: the call silently read, wrote or deleted that garbage row. Rejected as
        // AnyPut.create rejects an operation passed as an entity. N.stringOf converts a present Optional/Nullable/Holder as the
        // value it holds, so Optional.of(anyGet) made the same garbage row: an operation inside one is rejected too.
        final Object operation = heldOperation(rowKey);

        if (operation != null) {
            throw new IllegalArgumentException("Cannot use " + ClassUtil.getCanonicalClassName(operation.getClass())
                    + (operation == rowKey ? "" : " held by " + ClassUtil.getCanonicalClassName(rowKey.getClass()))
                    + " as a row key: it is an HBase operation, not a row-key value. Pass its row (for example getRow()) instead");
        }

        // WHY raw, not toValueBytes: a row is never read with legacy-text decoding (see getRowKeyValue), so the cell escape must
        // not apply. A wrapped EMPTY byte[] was the row "[]" (two ASCII bytes), the same row as a wrapped {'[', ']'} key, so one
        // entity overwrote the other's row; it is now the empty array, which the HBase operation constructors reject like a
        // bare empty byte[] key.
        return toRawBytes(rowKey);
    }

    // Shared by HBaseExecutor and the AnyAppend/AnyDelete/AnyIncrement/AnyPut row-key constructors, which hand the result
    // straight to an HBase constructor (Append/Delete/Increment/Put(byte[]...)) that does no null check of its own.
    // WHY: an empty value wrapper (an empty Optional, a Nullable or Holder of null...) passes the null check but converts to
    // null bytes, on which those constructors failed with a NullPointerException on row.length (and Delete(byte[], long,
    // NavigableMap) with a bare one from its null check), while the sliced of(Object, int, int) overloads (and AnyGet/
    // AnyRowMutations) reject the same key with an IllegalArgumentException.
    static byte[] toNonNullRowKeyBytes(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        final byte[] row = toRowKeyBytes(N.checkArgNotNull(rowKey, cs.rowKey));

        if (row == null) {
            throw new IllegalArgumentException("Row key has no byte representation (an empty value wrapper converts to no bytes): " + rowKey);
        }

        return row;
    }

    // Returns `value` if it is an HBase operation (Operation, Row) or an Any* wrapper, else the one a present
    // java.util.Optional, u.Optional, u.Nullable or Holder holds (nested ones included), else null.
    private static Object heldOperation(final Object value) {
        if (value instanceof Operation || value instanceof Row || value instanceof AnyOperation) {
            return value;
        } else if (value instanceof java.util.Optional<?> optional) {
            return optional.isPresent() ? heldOperation(optional.get()) : null;
        } else if (value instanceof u.Optional<?> optional) {
            return optional.isPresent() ? heldOperation(optional.get()) : null;
        } else if (value instanceof u.Nullable<?> nullable) {
            return nullable.isNotNull() ? heldOperation(nullable.get()) : null;
        } else if (value instanceof Holder<?> holder) {
            return holder.isNotNull() ? heldOperation(holder.value()) : null;
        }

        return null;
    }

    /**
     * Converts an arbitrary value that is a whole cell to its HBase byte representation (the {@code Object} values of
     * {@code AnyPut.addColumn} and {@code AnyPut.has}, which carry no declared type). A value that is not a whole cell is
     * converted with {@link #toRawBytes(Object)} instead: the fragment {@code AnyAppend.addColumn} appends, and the value
     * {@code has} looks for on an {@code AnyAppend}, {@code AnyIncrement} or {@code AnyDelete}.
     *
     * <p>Converts like {@link #toRawBytes(Object)}, with one difference: a {@code byte[]} held by a value wrapper
     * ({@code java.util.Optional}, {@code u.Optional}, {@code u.Nullable} or {@link Holder}, also nested) is escaped for the
     * read side's legacy-text decoding (see {@link #escapeLegacyByteArrayText(byte[])} and the class documentation,
     * "Byte-array conversion"): an empty array, and an array whose bytes are themselves exactly the text earlier versions
     * stored a wrapped array as, is written as the text form of its bytes ({@code Optional.of(new byte[0])} as {@code "[]"},
     * a wrapped {@code {'[', ']'}} as {@code "[91, 93]"}); any other wrapped array is written as its raw bytes. A property
     * typed as a wrapper of {@code byte[]} reads each of them back as the original array, and no two distinct arrays convert
     * to the same bytes. The value's runtime class decides here, since there is no declared type: a bare {@code byte[]}, a
     * {@code ByteBuffer} and a wrapped {@code ByteBuffer} are never escaped. An entity property is converted by its declared
     * type instead (see {@link #toValueBytes(Object, Type)}). The conversion of the (unwrapped) value is type-directed:</p>
     * <ul>
     *   <li>{@code null} &rarr; {@code null}</li>
     *   <li>{@code byte[]} &rarr; returned as-is (no defensive copy)</li>
     *   <li>{@link ByteBuffer} &rarr; a fresh byte array containing the buffer's remaining
     *       bytes (the source buffer's position is not mutated)</li>
     *   <li>{@link String} &rarr; UTF-8 bytes via {@link Bytes#toBytes(String)}</li>
     *   <li>Any other type &rarr; converted to a {@link String} via {@code N.stringOf(value)}
     *       and then to UTF-8 bytes; a value whose string form is {@code null}, such as an empty
     *       wrapper (see {@link #isEmptyValueWrapper(Object)}), &rarr; {@code null}, like a {@code null} value</li>
     * </ul>
     *
     * @param value the value to convert; may be {@code null}
     * @return the byte representation, or {@code null} if {@code value} is {@code null}, an empty value wrapper or its string
     *         form is {@code null}
     * @throws RuntimeException if converting {@code value} to bytes invokes a failing string conversion
     */
    static byte[] toValueBytes(final Object value) throws RuntimeException {
        final Object held = heldValue(value);

        return held != value && held instanceof final byte[] bytes ? escapeLegacyByteArrayText(bytes) : toRawBytes(held);
    }

    /**
     * Converts the value of an entity property (or of one version of a versioned property) declared as {@code declaredType}
     * to the bytes of its cell: the write-side mirror of the cell read ({@code getCellValue}) for the same type.
     *
     * <p>A property typed as a value wrapper of {@code byte[]} (any nesting), the only type whose cells are read with
     * legacy-text decoding, has its array escaped (see {@link #escapeLegacyByteArrayText(byte[])}). Every other type converts
     * through {@link #toRawBytes(Object)}, never escaped, because its cell is read without that decoding: a bare {@code byte[]}
     * or {@code ByteBuffer}, a wrapper of {@code ByteBuffer}, and a wrapper whose element type is not {@code byte[]}
     * ({@code Optional<Object>}, a raw {@code Optional}, an {@code Object} property) holding a {@code byte[]}.</p>
     *
     * @param value the property value; may be {@code null}
     * @param declaredType the type the cell is read back as; may be {@code null} (unknown: not escaped)
     * @return the cell bytes, or {@code null} if {@code value} is {@code null}, an empty value wrapper or its string form is
     *         {@code null}
     * @throws RuntimeException if converting {@code value} to bytes invokes a failing string conversion
     */
    // WHY the declared type and not the value's runtime class (as toValueBytes(Object) must use): the reader decides by the
    // declared type whether it decodes legacy text, so escaping an Optional<Object> property's byte[] would store text that is
    // read back as that text ("[91, 93]" for the two bytes "[]"), a new asymmetry.
    static byte[] toValueBytes(final Object value, final Type<?> declaredType) throws RuntimeException {
        final Object held = heldValue(value);

        return held instanceof final byte[] bytes && isWrappedByteArrayType(declaredType) ? escapeLegacyByteArrayText(bytes) : toRawBytes(held);
    }

    /**
     * Converts the value of one version of a versioned property of a nested bean to the bytes of its cell: like
     * {@link #toValueBytes(Object, Type)}, and when the reader also looks for the one text cell earlier versions wrote for the
     * whole property ({@code legacyTextType} is not {@code null}: see {@code legacyVersionedTextType}), a wrapped array whose
     * bytes are themselves exactly such text (see {@link #parseLegacyVersionedText(byte[], Type)}) is escaped too, written
     * in the text form of its bytes like an array that is canonical {@code byte[]} text.
     *
     * @param value the version's value; may be {@code null}
     * @param valueType the value type of the versioned property, as the read side resolves it for the same cell
     * @param legacyTextType the type whose legacy text the reader looks for in the cell, or {@code null} if it looks for none
     * @return the cell bytes, or {@code null} if {@code value} is {@code null}, an empty value wrapper or its string form is
     *         {@code null}
     * @throws RuntimeException if converting {@code value} to bytes invokes a failing string conversion
     */
    // WHY: the reader takes a cell that is exactly the legacy text of the whole property (the eight bytes "5:[1, 2]" for a
    // Box<HBaseColumn<Optional<byte[]>>> property) as that text, so an array holding those very bytes, stored raw, would read
    // back as another value at another version. The escaped form is canonical byte[] text, which the reader never takes as the
    // property's legacy text and decodes back to the array: every array round-trips, as in escapeLegacyByteArrayText.
    static byte[] toVersionedValueBytes(final Object value, final Type<?> valueType, final Type<?> legacyTextType) throws RuntimeException {
        final byte[] cellBytes = toValueBytes(value, valueType);

        // cellBytes is the held array itself unless it was already escaped (then it is canonical byte[] text, never legacy text
        // of the property)
        return legacyTextType != null && cellBytes != null && parseLegacyVersionedText(cellBytes, legacyTextType) != null ? Bytes.toBytes(N.stringOf(cellBytes))
                : cellBytes;
    }

    /**
     * Returns the bytes a value-wrapped {@code byte[]} is stored as in a cell: {@code bytes} itself, unless it is empty or is
     * itself exactly canonical legacy text (see {@link #parseLegacyByteArrayText(byte[])}), in which case the
     * {@code N.stringOf} text of {@code bytes} is returned ({@code "[]"} for an empty array, {@code "[91, 93]"} for the two
     * bytes {@code "[]"}, {@code "[91, 49, 44, 32, 50, 93]"} for the six bytes of {@code "[1, 2]"}).
     *
     * @param bytes the wrapped array; not {@code null}
     * @return the cell bytes
     */
    // WHY: the reader of a wrapper-of-byte[] cell (toBinaryValue) decodes a cell that is exactly canonical legacy text, to keep
    // reading what earlier versions wrote, and reads an empty cell as an empty inner wrapper. Stored raw, an array that happens
    // to BE such text (the six bytes of "[1, 2]") therefore read back as another value ({1, 2}), and an empty array and the two
    // bytes "[]" shared the cell "[]". Writing exactly those arrays (and the empty one) in the text form of their bytes makes
    // the reader's single decoding step return the original array: every array round-trips, and the encoding is injective (the
    // escaped arrays map to canonical texts, one per array; all others are non-empty non-canonical and map to themselves).
    static byte[] escapeLegacyByteArrayText(final byte[] bytes) {
        return bytes.length == 0 || isLegacyByteArrayText(bytes) ? Bytes.toBytes(N.stringOf(bytes)) : bytes;
    }

    /**
     * Converts an arbitrary value to its raw HBase byte representation: the conversion of row keys and operation attributes,
     * which are never read with legacy-text decoding, and of every cell value that is not a value-wrapped {@code byte[]}.
     *
     * <p>A present value wrapper ({@code java.util.Optional}, {@code u.Optional}, {@code u.Nullable} or {@link Holder}, also
     * nested) converts as the value it holds, so {@code Optional.of(bytes)} yields {@code bytes} itself (an empty array for a
     * wrapped empty array) and {@code Optional.of(byteBuffer)} the buffer's remaining bytes; an empty one converts like
     * {@code null}. Earlier versions converted a wrapped {@code byte[]} to its text ({@code "[1, -2]"}) and a wrapped
     * {@code ByteBuffer} to no bytes. Otherwise {@code null} converts to {@code null}, a {@code byte[]} to itself, a
     * {@link ByteBuffer} to a copy of its remaining bytes, a {@link String} to its UTF-8 bytes and any other value to the
     * UTF-8 bytes of its {@code N.stringOf} form ({@code null} if it has none).</p>
     *
     * @param value the value to convert; may be {@code null}
     * @return the byte representation, or {@code null} if {@code value} is {@code null}, an empty value wrapper or its string
     *         form is {@code null}
     * @throws RuntimeException if converting {@code value} to bytes invokes a failing string conversion
     */
    static byte[] toRawBytes(final Object value) throws RuntimeException {
        // WHY unwrap first: N.stringOf converts a present wrapper as the value it holds, but as TEXT, so Optional.of(bytes)
        // became the bytes of "[97, 98, 99]" (a row key, attribute, cell value and has(...) value alike) and Optional.of(buffer)
        // an EMPTY array (a ByteBuffer has no string form), unlike the bare byte[] / ByteBuffer. Unwrapping changes nothing for
        // other held values (their string form is the one N.stringOf gave the wrapper); an empty wrapper still yields null.
        final Object held = heldValue(value);

        if (held == null) {
            return null; // NOSONAR
        } else if (held instanceof byte[]) {
            return (byte[]) held;
        } else if (held instanceof ByteBuffer) {
            final ByteBuffer buffer = (ByteBuffer) held;
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.duplicate().get(bytes);
            return bytes;
        } else if (held instanceof String) {
            return Bytes.toBytes((String) held);
        } else {
            // N.stringOf returns null for an empty primitive wrapper (an empty OptionalInt, u.OptionalLong...), and
            // Bytes.toBytes(null) threw NullPointerException: such a value is stored like a null value instead.
            final String str = N.stringOf(held);

            return str == null ? null : Bytes.toBytes(str); // NOSONAR
        }
    }

    // Returns the value a present java.util.Optional, u.Optional, u.Nullable or Holder holds (nested ones unwrapped too), null
    // for an empty one, or `value` itself if it is no such wrapper. Primitive optionals (OptionalInt, u.OptionalLong...) are
    // left as they are: they hold no byte[] or ByteBuffer, and N.stringOf already converts them as their value.
    private static Object heldValue(final Object value) {
        Object result = value;

        while (true) {
            if (result instanceof java.util.Optional<?> optional) {
                result = optional.orElse(null);
            } else if (result instanceof u.Optional<?> optional) {
                result = optional.orElseNull();
            } else if (result instanceof u.Nullable<?> nullable) {
                result = nullable.orElseNull();
            } else if (result instanceof Holder<?> holder) {
                result = holder.value();
            } else {
                return result;
            }
        }
    }

    /**
     * Tests whether {@code value} is a value wrapper that holds no value: an empty JDK {@link java.util.Optional},
     * {@link java.util.OptionalInt}, {@link java.util.OptionalLong} or {@link java.util.OptionalDouble}; an empty abacus
     * {@code u.Optional} or primitive {@code u.OptionalXxx}; a {@code u.Nullable} that is empty or holds {@code null}; or a
     * {@link com.landawn.abacus.util.Holder} holding {@code null}. Their string form ({@code N.stringOf}) is {@code null},
     * so {@link #toValueBytes(Object)} converts them to {@code null}, and entity-to-{@link Put} conversion skips a property
     * holding one, as it skips a {@code null} property: an empty cell would read back as a present empty string (for a
     * present wrapper holding an empty one, see {@link #isSkippedValue(Object, Type)}).
     *
     * @param value the value to test; may be {@code null}
     * @return {@code true} if {@code value} is one of the wrappers above and holds no value; {@code false} otherwise,
     *         including for {@code null}
     */
    static boolean isEmptyValueWrapper(final Object value) {
        if (value == null) {
            return false;
        } else if (value instanceof java.util.Optional<?> optional) {
            return optional.isEmpty();
        } else if (value instanceof java.util.OptionalInt optional) {
            return optional.isEmpty();
        } else if (value instanceof java.util.OptionalLong optional) {
            return optional.isEmpty();
        } else if (value instanceof java.util.OptionalDouble optional) {
            return optional.isEmpty();
        } else if (value instanceof u.Optional<?> optional) {
            return optional.isEmpty();
        } else if (value instanceof u.Nullable<?> nullable) {
            return nullable.isNull();
        } else if (value instanceof u.OptionalInt optional) {
            return optional.isEmpty();
        } else if (value instanceof u.OptionalLong optional) {
            return optional.isEmpty();
        } else if (value instanceof u.OptionalDouble optional) {
            return optional.isEmpty();
        } else if (value instanceof u.OptionalBoolean optional) {
            return optional.isEmpty();
        } else if (value instanceof u.OptionalChar optional) {
            return optional.isEmpty();
        } else if (value instanceof u.OptionalByte optional) {
            return optional.isEmpty();
        } else if (value instanceof u.OptionalShort optional) {
            return optional.isEmpty();
        } else if (value instanceof u.OptionalFloat optional) {
            return optional.isEmpty();
        } else if (value instanceof Holder<?> holder) {
            return holder.isNull();
        }

        return false;
    }

    /**
     * Tests whether the entity writer ({@code AnyPut.create}, the mapper's {@code put}) writes no cell for {@code value}, the
     * value of a property (or of one version of a versioned property) whose cell is read back as {@code declaredType}: an
     * empty value wrapper (see {@link #isEmptyValueWrapper(Object)}), and a present {@code java.util.Optional},
     * {@code u.Optional}, {@code u.Nullable} or {@link Holder} that holds, possibly through further wrappers, an empty one
     * ({@code Optional.of(Optional.empty())}, {@code Optional.of(Holder.of(null))}, {@code Holder.of(Optional.empty())}),
     * unless the empty cell such a value converts to reads back as that very value, or as one whose innermost empty wrapper is
     * an equally empty one ({@code Nullable.empty()} and {@code Nullable.of(null)} count as the same, as for
     * {@link #isEmptyValueWrapper(Object)}: {@code Optional.of(Nullable.empty())} is written and reads back as
     * {@code Optional.of(Nullable.of(null))}). It does for a wrapper of {@code byte[]}
     * whose innermost wrapper is the empty one ({@code Optional.of(Optional.empty())} of an {@code Optional<Optional<byte[]>>}
     * property) and for a type whose innermost element reads an empty cell as {@code null} ({@code Optional<Optional<Integer>>});
     * it does not where that element reads it as a present value (an empty {@code String}, an empty {@code ByteBuffer}) or
     * where the empty wrapper is not the innermost one ({@code Optional.of(Optional.empty())} of an
     * {@code Optional<Optional<Optional<byte[]>>>} property reads back as {@code Optional.of(Optional.of(Optional.empty()))}).
     *
     * @param value the value to test; may be {@code null} ({@code false}: a {@code null} version value is written as an empty
     *        cell, a {@code null} property is skipped by the caller)
     * @param declaredType the type the read side reads the value's cell as
     * @return {@code true} if no cell is to be written for {@code value}
     */
    // WHY: an empty cell reads back as every wrapper level present down to the innermost one, which holds what the innermost
    // element type reads from "" (see getCellValue). Only an outermost empty wrapper was skipped, so a present wrapper holding
    // an empty one was written as an empty cell that read back as a value that was never written (Optional.of(Optional.of(""))
    // for Optional.of(Optional.empty()) of an Optional<Optional<String>> property). Such a value is now skipped like an empty
    // wrapper, unless reading its empty cell gives it back, which is decided by reading an empty cell of the declared type
    // here: that keeps exactly what round-tripped before. Computed only for a value that holds an empty wrapper, which is rare.
    static boolean isSkippedValue(final Object value, final Type<?> declaredType) {
        if (isEmptyValueWrapper(value)) {
            return true;
        }

        for (Object held = presentWrapperValue(value); held != null; held = presentWrapperValue(held)) {
            if (isEmptyValueWrapper(held)) {
                final Object emptyCellValue;

                try {
                    emptyCellValue = isBinaryType(declaredType) ? toBinaryValue(declaredType, N.EMPTY_BYTE_ARRAY, true) : declaredType.valueOf(Strings.EMPTY);
                } catch (final RuntimeException e) {
                    return true; // the empty cell would not even read back
                }

                return !holdsNoValueLike(value, emptyCellValue);
            }
        }

        return false;
    }

    // The value a present java.util.Optional, u.Optional, u.Nullable or Holder holds (not null), or null if `value` is no such
    // wrapper or an empty one.
    private static Object presentWrapperValue(final Object value) {
        if (value instanceof java.util.Optional<?> optional) {
            return optional.orElse(null);
        } else if (value instanceof u.Optional<?> optional) {
            return optional.orElseNull();
        } else if (value instanceof u.Nullable<?> nullable) {
            return nullable.orElseNull();
        } else if (value instanceof Holder<?> holder) {
            return holder.value();
        }

        return null;
    }

    // Whether `read` is `written`, a wrapper that holds, through present wrappers, an empty one: the same wrapper class at every
    // level, present where `written` is present and empty (see isEmptyValueWrapper) where `written` is empty.
    private static boolean holdsNoValueLike(final Object written, final Object read) {
        if (read == null || written.getClass() != read.getClass()) {
            return false;
        } else if (isEmptyValueWrapper(written)) {
            return isEmptyValueWrapper(read);
        } else if (isEmptyValueWrapper(read)) {
            return false;
        }

        final Object writtenHeld = presentWrapperValue(written);

        return writtenHeld != null && holdsNoValueLike(writtenHeld, presentWrapperValue(read));
    }

    /**
     * Decodes {@code len} bytes of a row key starting at {@code offset} as a UTF-8 string.
     *
     * @param bytes the backing byte array
     * @param offset the offset of the first byte to decode
     * @param len the number of bytes to decode
     * @return the decoded row-key string
     */
    static String toRowKeyString(final byte[] bytes, final int offset, final int len) {
        return Bytes.toString(bytes, offset, len);
    }

    /**
     * Decodes {@code len} bytes of a column family or qualifier starting at {@code offset}
     * as a UTF-8 string.
     *
     * @param bytes the backing byte array
     * @param offset the offset of the first byte to decode
     * @param len the number of bytes to decode
     * @return the decoded family/qualifier string
     */
    static String toFamilyQualifierString(final byte[] bytes, final int offset, final int len) {
        return Bytes.toString(bytes, offset, len);
    }

    /**
     * Decodes {@code len} bytes of a cell value starting at {@code offset} as a UTF-8 string.
     *
     * @param bytes the backing byte array
     * @param offset the offset of the first byte to decode
     * @param len the number of bytes to decode
     * @return the decoded value string
     */
    static String toValueString(final byte[] bytes, final int offset, final int len) {
        return Bytes.toString(bytes, offset, len);
    }

    /**
     * Returns the row key of {@code cell} decoded as a UTF-8 string.
     *
     * @param cell the cell whose row key is read; must not be {@code null}
     * @return the row-key string of {@code cell}
     * @throws IllegalArgumentException if {@code cell} is {@code null}
     */
    static String getRowKeyString(final Cell cell) throws IllegalArgumentException {
        N.checkArgNotNull(cell, cs.cell);

        return toRowKeyString(cell.getRowArray(), cell.getRowOffset(), cell.getRowLength());
    }

    /**
     * Returns the column family of {@code cell} decoded as a UTF-8 string.
     *
     * @param cell the cell whose column family is read; must not be {@code null}
     * @return the column-family string of {@code cell}
     * @throws IllegalArgumentException if {@code cell} is {@code null}
     */
    static String getFamilyString(final Cell cell) throws IllegalArgumentException {
        N.checkArgNotNull(cell, cs.cell);

        return toFamilyQualifierString(cell.getFamilyArray(), cell.getFamilyOffset(), cell.getFamilyLength());
    }

    /**
     * Returns the column qualifier of {@code cell} decoded as a UTF-8 string.
     *
     * @param cell the cell whose column qualifier is read; must not be {@code null}
     * @return the column-qualifier string of {@code cell}
     * @throws IllegalArgumentException if {@code cell} is {@code null}
     */
    static String getQualifierString(final Cell cell) throws IllegalArgumentException {
        N.checkArgNotNull(cell, cs.cell);

        return toFamilyQualifierString(cell.getQualifierArray(), cell.getQualifierOffset(), cell.getQualifierLength());
    }

    /**
     * Returns the value of {@code cell} decoded as a UTF-8 string.
     *
     * @param cell the cell whose value is read; must not be {@code null}
     * @return the value string of {@code cell}
     * @throws IllegalArgumentException if {@code cell} is {@code null}
     */
    static String getValueString(final Cell cell) throws IllegalArgumentException {
        N.checkArgNotNull(cell, cs.cell);

        return toValueString(cell.getValueArray(), cell.getValueOffset(), cell.getValueLength());
    }

    /**
     * Closes this executor, releasing the underlying {@link Admin} and {@link Connection}.
     *
     * <p>This method closes the {@link Admin} first and then the wrapped {@link Connection}
     * (if it has not already been closed). After this call, the executor must not be used
     * for further operations. Because the connection supplied at construction is shared with
     * this executor and closed here, do not pass in a connection that other components
     * still need.</p>
     *
     * <p><strong>Note:</strong> the {@link AsyncExecutor} passed at construction is
     * <em>not</em> shut down by this method; its lifecycle is the caller's responsibility.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * HBaseExecutor executor = new HBaseExecutor(connection);
     * try {
     *     // perform HBase operations
     * } finally {
     *     executor.close();
     * }
     * }</pre>
     *
     * @throws IOException if closing {@link Admin} or {@link Connection} fails. If both fail with distinct
     *         exceptions, the admin failure is thrown and the connection failure is attached as suppressed.
     * @throws RuntimeException if either resource throws a runtime exception while closing
     * @throws Error if either resource throws an error while closing
     */
    public void close() throws IOException, RuntimeException, Error {
        Throwable failure = null;

        try {
            if (admin != null) {
                admin.close();
            }
        } catch (final Throwable e) { // close the connection even when Admin.close fails
            failure = e;
        }

        try {
            if (conn != null && !conn.isClosed()) {
                conn.close();
            }
        } catch (final Throwable e) {
            if (failure == null) {
                failure = e;
            } else if (failure != e) {
                failure.addSuppressed(e);
            }
        }

        if (failure instanceof IOException e) {
            throw e;
        } else if (failure instanceof RuntimeException e) {
            throw e;
        } else if (failure instanceof Error e) {
            throw e;
        } else if (failure != null) {
            throw new IOException(failure);
        }
    }

    /**
     * A type-safe mapper that provides simplified CRUD operations for a specific entity type.
     *
     * <p>This mapper encapsulates HBase operations for a particular entity class, providing
     * a higher-level, object-oriented interface that handles the conversion between Java
     * objects and HBase data automatically.</p>
     *
     * <p>Key features:</p>
     * <ul>
     * <li>Type-safe operations with compile-time checking</li>
     * <li>Automatic object-to-HBase mapping and vice versa</li>
     * <li>Support for batch operations</li>
     * <li>Integration with scanning operations</li>
     * <li>Configurable naming policies</li>
     * </ul>
     *
     * <p>This class is typically obtained through {@link HBaseExecutor#mapper(Class)} or
     * {@link HBaseExecutor#mapper(Class, String, NamingPolicy)} methods.</p>
     *
     * @param <T> the entity type that this mapper handles
     * @param <K> the row key type for the entity
     * @since 1.0
     * @see HBaseExecutor#mapper(Class)
     * @see HBaseExecutor#mapper(Class, String, NamingPolicy)
     */
    public static class HBaseMapper<T, K> {
        private final HBaseExecutor hbaseExecutor;
        private final String tableName;
        private final Class<T> targetEntityClass;
        private final String rowKeyPropName;
        private final NamingPolicy namingPolicy;

        /**
         * Constructs an {@code HBaseMapper} for {@code targetEntityClass} bound to
         * {@code tableName} on the given executor.
         *
         * <p>Instances are normally obtained via {@link HBaseExecutor#mapper(Class)} or
         * {@link HBaseExecutor#mapper(Class, String, NamingPolicy)} rather than constructed
         * directly. The entity class must be a JavaBean class with exactly one ID property
         * ({@code @Id}-annotated or, when no property is annotated, a conventionally typed
         * property named {@code id}), which is used as the row key unless another property was registered
         * through the deprecated {@link HBaseExecutor#registerRowKeyProperty(Class, String)}.</p>
         *
         * @param targetEntityClass the entity class this mapper handles
         * @param hbaseExecutor the executor that performs the underlying HBase operations
         * @param tableName the HBase table name to bind this mapper to; must not be {@code null} or empty
         * @param namingPolicy the naming policy for column name conversion; {@code null} maps to {@link NamingPolicy#CAMEL_CASE}
         * @throws IllegalArgumentException if {@code targetEntityClass} is {@code null}, is not a bean class (a {@link Map}, even an
         *         {@code @Entity}-annotated {@code Map} subclass, is not one), or has no or more than one
         *         ID property; if {@code hbaseExecutor} is {@code null}; or if {@code tableName} is {@code null} or empty
         */
        HBaseMapper(final Class<T> targetEntityClass, final HBaseExecutor hbaseExecutor, final String tableName, final NamingPolicy namingPolicy)
                throws IllegalArgumentException {
            N.checkArgNotNull(targetEntityClass, cs.targetEntityClass);
            N.checkArgument(Beans.isBeanClass(targetEntityClass), "{} is not an entity class with getter/setter method",
                    ClassUtil.getCanonicalClassName(targetEntityClass));

            // WHY: Beans.isBeanClass accepts an @Entity-annotated Map subclass, whose bean properties are its Map getters
            // (keySet, values, entrySet, size, empty). Such a mapper could never read a row (toEntity rejects Map types), and
            // its put mapped those getters instead of the entries, so reject a Map up front, as a plain Map already is.
            N.checkArgument(!Map.class.isAssignableFrom(targetEntityClass), "{} is a Map, not an entity class with getter/setter method",
                    ClassUtil.getCanonicalClassName(targetEntityClass));

            final List<String> idPropNames = QueryUtil.idPropNames(targetEntityClass);

            if (idPropNames.size() != 1) {
                throw new IllegalArgumentException(
                        "No or multiple ids: " + idPropNames + " defined/annotated in class: " + ClassUtil.getCanonicalClassName(targetEntityClass));
            }

            N.checkArgNotNull(hbaseExecutor, cs.hbaseExecutor);
            N.checkArgNotEmpty(tableName, cs.tableName);

            this.hbaseExecutor = hbaseExecutor;
            this.tableName = tableName;
            this.targetEntityClass = targetEntityClass;
            rowKeyPropName = idPropNames.get(0);

            this.namingPolicy = namingPolicy == null ? NamingPolicy.CAMEL_CASE : namingPolicy;
        }

        /**
         * Checks if an entity with the specified row key exists in the table.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * HBaseMapper<User, String> mapper = executor.mapper(User.class);
         * boolean present = mapper.exists("user123");   // true if a row keyed "user123" exists
         * }</pre>
         *
         * @param rowKey the row key to check
         * @return {@code true} if an entity with the given row key exists, {@code false} otherwise
         * @throws IllegalArgumentException if a row key is an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}) or its byte representation is {@code null}, empty or exceeds 32,767 bytes; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws RuntimeException if converting a row key to bytes invokes a failing string conversion
         * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
         */
        public boolean exists(final K rowKey) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            return hbaseExecutor.exists(tableName, new Get(toRowKeyBytes(rowKey)));
        }

        /**
         * Checks if entities with the specified row keys exist in the table.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<Boolean> flags = mapper.exists(N.asList("user123", "user456"));
         * // flags is positionally aligned with the input keys
         *
         * List<Boolean> empty = mapper.exists(N.<String> emptyList());   // returns [] (empty list)
         * }</pre>
         *
         * @param rowKeys the collection of row keys to check; {@code null} is treated as an empty
         *        collection and yields an empty list
         * @return a list of Boolean values corresponding to each row key, where {@code true}
         *         indicates the entity exists
         * @throws IllegalArgumentException if a row key is an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}) or its byte representation is {@code null}, empty or exceeds 32,767 bytes; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws RuntimeException if converting a row key to bytes invokes a failing string conversion
         * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
         */
        public List<Boolean> exists(final Collection<? extends K> rowKeys) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            if (N.isEmpty(rowKeys)) {
                return hbaseExecutor.exists(tableName, N.<Get> emptyList());
            }

            final List<Get> gets = new ArrayList<>(rowKeys.size());

            for (final K rowKey : rowKeys) {
                gets.add(new Get(toRowKeyBytes(rowKey)));
            }

            return hbaseExecutor.exists(tableName, gets);
        }

        /**
         * Retrieves an entity by its row key.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = mapper.get("user123");      // mapped entity
         * User missing = mapper.get("no_such");   // returns null (no matching row)
         * }</pre>
         *
         * @param rowKey the row key of the entity to retrieve
         * @return the entity object, or the type's default value (typically {@code null} for bean classes)
         *         when no row matches the given key
         * @throws IllegalArgumentException if a row key is an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}) or its byte representation is {@code null}, empty or exceeds 32,767 bytes; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules; or if preparing the target entity's
         *         row-key metadata finds an unsupported property type or a missing getter or setter
         * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
         * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
         */
        public T get(final K rowKey) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            return hbaseExecutor.get(tableName, new Get(toRowKeyBytes(rowKey)), targetEntityClass);
        }

        /**
         * Retrieves multiple entities by their row keys.
         *
         * <p>Row keys that do not exist in the table are skipped — the returned list
         * may contain fewer elements than {@code rowKeys} and the order does not
         * necessarily correspond positionally to the input collection.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> users = mapper.get(N.asList("user123", "user456"));
         * // users contains only the rows that were found
         *
         * List<User> empty = mapper.get(N.<String> emptyList());   // returns [] (empty list)
         * }</pre>
         *
         * @param rowKeys the collection of row keys to retrieve; {@code null} is treated as an empty
         *        collection and yields an empty list
         * @return a list of entity objects for the row keys that were found
         * @throws IllegalArgumentException if a row key is an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}) or its byte representation is {@code null}, empty or exceeds 32,767 bytes; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules; or if preparing the target entity's
         *         row-key metadata finds an unsupported property type or a missing getter or setter
         * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
         * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
         */
        public List<T> get(final Collection<? extends K> rowKeys) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            if (N.isEmpty(rowKeys)) {
                return hbaseExecutor.get(tableName, N.<Get> emptyList(), targetEntityClass);
            }

            final List<Get> gets = new ArrayList<>(rowKeys.size());

            for (final K rowKey : rowKeys) {
                gets.add(new Get(toRowKeyBytes(rowKey)));
            }

            return hbaseExecutor.get(tableName, gets, targetEntityClass);
        }

        /**
         * Stores an entity in the table.
         *
         * <p>The row key is extracted from the entity's ID property ({@code @Id}-annotated or, when no
         * property is annotated, a conventionally typed property named {@code id}), or from the property registered for the
         * entity's class through the deprecated {@link HBaseExecutor#registerRowKeyProperty(Class, String)}, which takes
         * precedence; the entity's other properties are mapped to HBase columns according to the configured naming policy.
         * A property whose value is {@code null} or an empty value wrapper (an empty {@code Optional}, {@code OptionalInt},
         * {@code Nullable} and the like, or a {@code Holder} of {@code null}), or, as a rule, a present wrapper holding such an
         * empty one ({@code Optional.of(Optional.empty())}), is not written, so reading the row back leaves it at the value a
         * new instance has (see {@link AnyPut#create(Object, NamingPolicy)} and the {@link AnyPut} class documentation).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User();
         * user.setId("user123");
         * user.setName("John");
         * mapper.put(user);   // void; row keyed by user.getId() is stored
         * }</pre>
         *
         * @param entityToPut the entity to store; must not be {@code null}
         * @throws IllegalArgumentException if {@code entityToPut} is {@code null}, is not a bean or has missing, multiple or unsupported row-key
         *         properties, its row-key value is {@code null} or an empty value wrapper (no byte representation), empty or exceeds 32,767 bytes,
         *         a column version is negative or does not fit its versioned map's key type, or an encoded column
         *         family exceeds 127 bytes; also if HBase rejects a mutation with no cells or a cell exceeds the configured maximum KeyValue size; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws NullPointerException if a versioned column collection or map contains a {@code null}
         *         {@code HBaseColumn}
         * @throws RuntimeException if reading an entity property or converting its row key or column values to bytes fails
         * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
         */
        public void put(final T entityToPut) throws IllegalArgumentException, NullPointerException, RuntimeException, UncheckedIOException {
            N.checkArgNotNull(entityToPut, cs.entityToPut);

            hbaseExecutor.put(tableName, AnyPut.create(entityToPut, namingPolicy).val());
        }

        /**
         * Stores multiple entities in the table in a batch operation.
         *
         * <p>Each entity is mapped as by {@link #put(Object)}: a property whose value is {@code null} or an empty value
         * wrapper is not written.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = new User();
         * user.setId("user123");
         * user.setName("John");
         * mapper.put(N.asList(user));   // void; the row is stored
         *
         * mapper.put(N.<User> emptyList());   // void; no-op
         * }</pre>
         *
         * @param entitiesToPut the collection of entities to store; must not be {@code null} and
         *        must not contain {@code null} elements
         * @throws IllegalArgumentException if {@code entitiesToPut} is {@code null} or contains a {@code null} element, an entity is not a bean or
         *         has missing, multiple or unsupported row-key properties, its row-key value is {@code null} or an empty value wrapper (no byte
         *         representation), empty or exceeds 32,767 bytes, a column version is negative or does not fit its versioned map's key type, or an encoded column family exceeds 127 bytes;
         *         also if HBase rejects a mutation with no cells or a cell exceeds the configured maximum KeyValue size; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws NullPointerException if a versioned column collection or map contains a {@code null}
         *         {@code HBaseColumn}
         * @throws RuntimeException if reading an entity property or converting its row key or column values to bytes fails
         * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
         */
        public void put(final Collection<? extends T> entitiesToPut)
                throws IllegalArgumentException, NullPointerException, RuntimeException, UncheckedIOException {
            N.checkArgNotNull(entitiesToPut, cs.entitiesToPut);

            hbaseExecutor.put(tableName, AnyPut.toPut(entitiesToPut, namingPolicy));
        }

        /**
         * Deletes an entity from the table.
         *
         * <p>The row key is read from the same property {@link #put(Object)} writes it from: the entity's ID property
         * ({@code @Id}-annotated or, when no property is annotated, a conventionally typed property named {@code id}), or the
         * property registered for the entity's class through the deprecated
         * {@link HBaseExecutor#registerRowKeyProperty(Class, String)}, which takes precedence.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * User user = mapper.get("user123");
         * if (user != null) {
         *     mapper.delete(user);   // void; row keyed by user.getId() is removed
         * }
         * }</pre>
         *
         * @param entityToDelete the entity to delete; must not be {@code null}
         * @throws IllegalArgumentException if {@code entityToDelete} is {@code null}, its class has multiple or unsupported row-key properties
         *         (as for {@link #put(Object)}), its row-key value is {@code null} or an empty value wrapper (no byte representation), or the
         *         byte representation of its row-key value is empty or exceeds 32,767 bytes; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws RuntimeException if reading an entity's row-key property or converting its value to bytes fails
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         */
        public void delete(final T entityToDelete) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            N.checkArgNotNull(entityToDelete, cs.entityToDelete);

            deleteByRowKey(getRowKey(entityToDelete));
        }

        // Reads the row key from the property that put(entity) writes it from (AnyPut.create): a property registered through
        // registerRowKeyProperty takes precedence over the ID property there, so it must here too, or delete(entity) would
        // remove a different row than the one put(entity) wrote.
        // WHY getRowKeySetMethod rather than a cache lookup: AnyPut.create resolves (and caches) the row-key property of the
        // entity's own class. A subclass declaring its own @Id that had not been put or read yet had no cache entry, so it was
        // deleted by the mapped class's ID property (another row), and by its own @Id only after a put or get of that class.
        @SuppressWarnings("unchecked")
        private K getRowKey(final T entity) throws IllegalArgumentException {
            N.checkArgNotNull(entity, cs.entity);

            final Method rowKeySetMethod = getRowKeySetMethod(entity.getClass());
            final String propName = rowKeySetMethod == null ? rowKeyPropName : Beans.getPropNameByMethod(rowKeySetMethod);

            return (K) Beans.getPropValue(entity, propName);
        }

        /**
         * Deletes multiple entities from the table in a batch operation.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> users = mapper.get(N.asList("user123", "user456"));
         * mapper.delete(users);   // void; the row of every entity is removed
         * }</pre>
         *
         * @param entitiesToDelete the collection of entities to delete; {@code null} is treated as an
         *        empty collection and is a no-op
         * @throws IllegalArgumentException if any element of {@code entitiesToDelete} is {@code null}, an element's class has multiple or
         *         unsupported row-key properties, an element's row-key value is
         *         {@code null} or an empty value wrapper (no byte representation), or the byte representation of an entity's row-key value is
         *         empty or exceeds 32,767 bytes; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws RuntimeException if reading an entity's row-key property or converting its value to bytes fails
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         */
        public void delete(final Collection<? extends T> entitiesToDelete) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            if (N.isEmpty(entitiesToDelete)) {
                hbaseExecutor.delete(tableName, N.<Delete> emptyList());
                return;
            }

            final List<Delete> deletes = new ArrayList<>(entitiesToDelete.size());
            Class<?> cachedClass = null;
            String cachedPropName = null;

            for (final T entity : entitiesToDelete) {
                N.checkArgNotNull(entity, cs.entity);

                final Class<?> cls = entity.getClass();

                if (cls != cachedClass) {
                    final Method rowKeySetMethod = getRowKeySetMethod(cls);
                    cachedPropName = rowKeySetMethod == null ? rowKeyPropName : Beans.getPropNameByMethod(rowKeySetMethod);
                    cachedClass = cls;
                }

                deletes.add(new Delete(toNonNullRowKeyBytes(Beans.getPropValue(entity, cachedPropName))));
            }

            hbaseExecutor.delete(tableName, deletes);
        }

        /**
         * Deletes an entity by its row key.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * mapper.deleteByRowKey("user123");   // void; row "user123" removed (no-op if absent)
         * }</pre>
         *
         * @param rowKey the row key of the entity to delete; must not be {@code null}
         * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}) or an empty value wrapper such as {@code Optional.empty()} (which
         *         has no byte representation), or its byte representation is empty or exceeds 32,767 bytes; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws RuntimeException if converting a row key to bytes invokes a failing string conversion
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         */
        public void deleteByRowKey(final K rowKey) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            hbaseExecutor.delete(tableName, new Delete(toNonNullRowKeyBytes(rowKey)));
        }

        /**
         * Deletes multiple entities by their row keys in a batch operation.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * mapper.deleteByRowKey(N.asList("user123", "user456"));   // void; both rows removed
         *
         * mapper.deleteByRowKey(N.<String> emptyList());   // void; no-op
         * }</pre>
         *
         * @param rowKeys the collection of row keys to delete; {@code null} is treated as an empty
         *        collection and is a no-op
         * @throws IllegalArgumentException if a row key is {@code null}, an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}) or an empty value wrapper such as {@code Optional.empty()} (which has
         *         no byte representation), or its byte representation is empty or exceeds 32,767 bytes; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws RuntimeException if converting a row key to bytes invokes a failing string conversion
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         */
        public void deleteByRowKey(final Collection<? extends K> rowKeys) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            if (N.isEmpty(rowKeys)) {
                hbaseExecutor.delete(tableName, N.<Delete> emptyList());
                return;
            }

            final List<Delete> deletes = new ArrayList<>(rowKeys.size());

            for (final K rowKey : rowKeys) {
                deletes.add(new Delete(toNonNullRowKeyBytes(rowKey)));
            }

            hbaseExecutor.delete(tableName, deletes);
        }

        /**
         * Tests whether the specified AnyGet operation would return any results on this mapper's table.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * boolean hasEmail = mapper.exists(AnyGet.of("user123").addColumn("info", "email"));
         * }</pre>
         *
         * @param anyGet the AnyGet operation specifying what to check; must not be {@code null}
         * @return {@code true} if the data exists, {@code false} otherwise
         * @throws IllegalArgumentException if {@code anyGet} is {@code null}; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
         * @see AnyGet
         */
        public boolean exists(final AnyGet anyGet) throws IllegalArgumentException, UncheckedIOException {
            N.checkArgNotNull(anyGet, cs.anyGet);

            return hbaseExecutor.exists(tableName, anyGet.val());
        }

        /**
         * Tests whether the specified AnyGet operations would return any results on this mapper's table.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<Boolean> flags = mapper.exists(N.asList(
         *         AnyGet.of("user123"), AnyGet.of("user456")));
         * // flags is positionally aligned with the input list
         * }</pre>
         *
         * @param anyGets the list of AnyGet operations to check; must not be {@code null} and must
         *        not contain {@code null} elements
         * @return a list of Boolean values corresponding to each AnyGet operation
         * @throws IllegalArgumentException if {@code anyGets} is {@code null} or contains a {@code null} element; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
         * @see AnyGet
         */
        public List<Boolean> exists(final List<AnyGet> anyGets) throws IllegalArgumentException, UncheckedIOException {
            return hbaseExecutor.exists(tableName, AnyGet.toGet(anyGets));
        }

        /**
         * Retrieves an entity using an AnyGet operation.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * // Read up to 1000 versions of each cell for this row
         * User user = mapper.get(AnyGet.of("user123").readVersions(1000));   // null if the row is missing
         * }</pre>
         *
         * @param anyGet the AnyGet operation specifying what to retrieve; must not be {@code null}
         * @return the entity object, or the type's default value (typically {@code null} for bean classes)
         *         when no row matches
         * @throws IllegalArgumentException if {@code anyGet} is {@code null}; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules; or if preparing the target entity's
         *         row-key metadata finds an unsupported property type or a missing getter or setter
         * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
         * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
         * @see AnyGet
         */
        public T get(final AnyGet anyGet) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.get(tableName, anyGet, targetEntityClass);
        }

        /**
         * Retrieves multiple entities using AnyGet operations.
         *
         * <p>AnyGet operations whose rows do not exist in the table are skipped — the returned list
         * may contain fewer elements than {@code anyGets} and the order does not
         * necessarily correspond positionally to the input list.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * List<User> users = mapper.get(N.asList(
         *         AnyGet.of("user123"), AnyGet.of("user456")));
         * // users contains only the rows that were found
         * }</pre>
         *
         * @param anyGets the list of AnyGet operations to execute; must not be {@code null} and must
         *        not contain {@code null} elements
         * @return a list of entity objects for the operations whose rows were found
         * @throws IllegalArgumentException if {@code anyGets} is {@code null} or contains a {@code null} element; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules; or if preparing the target entity's
         *         row-key metadata finds an unsupported property type or a missing getter or setter
         * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
         * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
         * @see AnyGet
         */
        public List<T> get(final List<AnyGet> anyGets) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.get(tableName, anyGets, targetEntityClass);
        }

        /**
         * Scans a column family and returns a stream of entities.
         *
         * <p>The stream is lazy and owns the underlying table/scanner; always close it
         * (a try-with-resources block) to avoid leaking the table connection.</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * try (Stream<User> users = mapper.scan("info")) {
         *     List<User> all = users.toList();
         * }
         * }</pre>
         *
         * @param family the name of the column family to scan; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
         * @return a lazy stream of entity objects
         * @see Stream
         */
        public Stream<T> scan(final String family) {
            return hbaseExecutor.scan(tableName, family, targetEntityClass);
        }

        /**
         * Scans a specific column and returns a stream of entities.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * try (Stream<User> users = mapper.scan("info", "email")) {
         *     users.forEach(System.out::println);
         * }
         * }</pre>
         *
         * @param family the name of the column family; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
         * @param qualifier the column qualifier
         * @return a lazy stream of entity objects
         * @see Stream
         */
        public Stream<T> scan(final String family, final String qualifier) {
            return hbaseExecutor.scan(tableName, family, qualifier, targetEntityClass);
        }

        /**
         * Scans a column family (byte array) and returns a stream of entities.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * try (Stream<User> users = mapper.scan(Bytes.toBytes("info"))) {
         *     long count = users.count();
         * }
         * }</pre>
         *
         * @param family the column family as a byte array; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
         * @return a lazy stream of entity objects
         * @see Stream
         */
        public Stream<T> scan(final byte[] family) {
            return hbaseExecutor.scan(tableName, family, targetEntityClass);
        }

        /**
         * Scans a specific column (byte arrays) and returns a stream of entities.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * try (Stream<User> users = mapper.scan(Bytes.toBytes("info"), Bytes.toBytes("email"))) {
         *     List<User> all = users.toList();
         * }
         * }</pre>
         *
         * @param family the column family as a byte array; a {@code null} family is accepted here, but HBase cannot serialize it, so consuming the stream fails
         * @param qualifier the column qualifier as a byte array
         * @return a lazy stream of entity objects
         * @see Stream
         */
        public Stream<T> scan(final byte[] family, final byte[] qualifier) {
            return hbaseExecutor.scan(tableName, family, qualifier, targetEntityClass);
        }

        /**
         * Scans using an AnyScan specification and returns a stream of entities.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * try (Stream<User> users = mapper.scan(AnyScan.create())) {
         *     long total = users.count();   // every row in the mapper's table
         * }
         * }</pre>
         *
         * @param anyScan the AnyScan operation defining the scan parameters; must not be {@code null}
         * @return a lazy stream of entity objects
         * @throws IllegalArgumentException if {@code anyScan} is {@code null}
         * @see AnyScan
         * @see Stream
         */
        public Stream<T> scan(final AnyScan anyScan) throws IllegalArgumentException {
            return hbaseExecutor.scan(tableName, anyScan, targetEntityClass);
        }

        /**
         * Stores data in HBase on this mapper's table using an AnyPut operation.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * mapper.put(AnyPut.of("user123").addColumn("info", "name", "John"));   // void
         * }</pre>
         *
         * @param anyPut the AnyPut operation containing the data to store; must not be {@code null}
         * @throws IllegalArgumentException if {@code anyPut} is {@code null}; also if HBase rejects a mutation with no cells or a cell exceeds the
         *         configured maximum KeyValue size; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
         * @see AnyPut
         */
        public void put(final AnyPut anyPut) throws IllegalArgumentException, UncheckedIOException {
            hbaseExecutor.put(tableName, anyPut);
        }

        /**
         * Stores multiple rows of data in HBase on this mapper's table using a list of AnyPut operations.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * mapper.put(N.asList(
         *         AnyPut.of("user123").addColumn("info", "name", "John"),
         *         AnyPut.of("user456").addColumn("info", "name", "Jane")));   // void
         * }</pre>
         *
         * @param anyPuts the list of AnyPut operations to execute; must not be {@code null} and must
         *        not contain {@code null} elements
         * @throws IllegalArgumentException if {@code anyPuts} is {@code null} or contains a {@code null} element; also if HBase rejects a mutation
         *         with no cells or a cell exceeds the configured maximum KeyValue size; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
         * @see AnyPut
         */
        public void put(final List<AnyPut> anyPuts) throws IllegalArgumentException, UncheckedIOException {
            hbaseExecutor.put(tableName, anyPuts);
        }

        /**
         * Deletes data from HBase on this mapper's table using an AnyDelete operation.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * // Delete a single column rather than the whole row
         * mapper.delete(AnyDelete.of("user123").addColumn("info", "email"));   // void
         * }</pre>
         *
         * @param anyDelete the AnyDelete operation specifying what to delete; must not be {@code null}
         * @throws IllegalArgumentException if {@code anyDelete} is {@code null}; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         * @see AnyDelete
         */
        public void delete(final AnyDelete anyDelete) throws IllegalArgumentException, UncheckedIOException {
            hbaseExecutor.delete(tableName, anyDelete);
        }

        /**
         * Deletes multiple rows or cells from HBase on this mapper's table using a list of AnyDelete operations.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * mapper.delete(N.asList(
         *         AnyDelete.of("user123"), AnyDelete.of("user456")));   // void; both rows removed
         * }</pre>
         *
         * @param anyDeletes the list of AnyDelete operations to execute; must not be {@code null} and
         *        must not contain {@code null} elements
         * @throws IllegalArgumentException if {@code anyDeletes} is {@code null} or contains a {@code null} element; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         * @see AnyDelete
         */
        public void delete(final List<AnyDelete> anyDeletes) throws IllegalArgumentException, UncheckedIOException {
            hbaseExecutor.delete(tableName, anyDeletes);
        }

        /**
         * Performs multiple mutations atomically on a single row on this mapper's table
         * using an AnyRowMutations operation.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * AnyRowMutations rm = AnyRowMutations.of("user123")
         *         .add(new Put(Bytes.toBytes("user123"))
         *                 .addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("John")));   // add(..) throws IOException
         * mapper.mutateRow(rm);                                                                               // void; mutations applied atomically
         * }</pre>
         *
         * @param rm the AnyRowMutations containing the mutations to perform; must not be {@code null}
         * @throws IllegalArgumentException if {@code rm} is {@code null}; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or applying the row mutations fails with an {@link IOException}
         * @see AnyRowMutations
         */
        public void mutateRow(final AnyRowMutations rm) throws IllegalArgumentException, UncheckedIOException {
            hbaseExecutor.mutateRow(tableName, rm);
        }

        /**
         * Appends values to one or more columns within a single row on this mapper's table
         * using an AnyAppend operation.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Result result = mapper.append(
         *         AnyAppend.of("user123").addColumn("logs", "access", ",2023-10-15"));
         * // With the default return-results setting, result holds the post-append values.
         * }</pre>
         *
         * @param append the AnyAppend operation specifying the values to append; must not be {@code null}
         * @return the post-append values when return-results is enabled; HBase may return
         *         {@code null} when {@link Append#setReturnResults(boolean)} is set to {@code false}
         * @throws IllegalArgumentException if {@code append} is {@code null}; also if HBase rejects a mutation with no cells; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or appending the cell values fails with an {@link IOException}
         * @see AnyAppend
         */
        public Result append(final AnyAppend append) throws IllegalArgumentException, UncheckedIOException {
            return hbaseExecutor.append(tableName, append);
        }

        /**
         * Increments one or more column values within a single row on this mapper's table
         * using an AnyIncrement operation.
         *
         * <p>The cells must hold 8-byte long counters, not the decimal text {@code put} and entity mapping write for a number
         * (see {@link HBaseExecutor#increment(String, Increment)}).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Result result = mapper.increment(
         *         AnyIncrement.of("user123").addColumn("stats", "login_count", 1));
         * // With the default return-results setting, result holds the post-increment values.
         * }</pre>
         *
         * @param increment the AnyIncrement operation specifying the values to increment; must not be {@code null}
         * @return the post-increment values when return-results is enabled; callers that set
         *         {@link Increment#setReturnResults(boolean)} to {@code false} must not rely on returned values
         * @throws IllegalArgumentException if {@code increment} is {@code null}; also if HBase rejects a mutation with no cells; also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or incrementing the cell values fails with an {@link IOException}
         * @see AnyIncrement
         */
        public Result increment(final AnyIncrement increment) throws IllegalArgumentException, UncheckedIOException {
            return hbaseExecutor.increment(tableName, increment);
        }

        /**
         * Atomically increments a single column's numeric value on this mapper's table.
         *
         * <p>Delegates to
         * {@link HBaseExecutor#incrementColumnValue(String, Object, String, String, long)}
         * with the mapper's bound table name. The cell must hold an 8-byte long counter, not the decimal text {@code put}
         * and entity mapping write for a number (see {@link HBaseExecutor#increment(String, Increment)}).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * long newValue = mapper.incrementColumnValue("user123", "stats", "login_count", 1);
         * }</pre>
         *
         * @param rowKey the row key (converted via {@link HBaseExecutor#toRowKeyBytes(Object)})
         * @param family the column family name (converted via {@link HBaseExecutor#toFamilyQualifierBytes(String)})
         * @param qualifier the column qualifier name (converted via {@link HBaseExecutor#toFamilyQualifierBytes(String)})
         * @param amount the amount to add (negative values decrement)
         * @return the value of the column after the increment
         * @throws IllegalArgumentException if {@code rowKey} is an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}), or this mapper's table name violates HBase's namespace or table-qualifier
         *         naming rules
         * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}, including when HBase
         *         rejects a null row key or family
         * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
         */
        public long incrementColumnValue(final Object rowKey, final String family, final String qualifier, final long amount)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.incrementColumnValue(tableName, rowKey, family, qualifier, amount);
        }

        /**
         * Atomically increments a single column's numeric value on this mapper's table with the
         * specified {@link Durability} guarantee.
         *
         * <p>The cell must hold an 8-byte long counter, not the decimal text {@code put} and entity mapping write for a number
         * (see {@link HBaseExecutor#increment(String, Increment)}).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * long newValue = mapper.incrementColumnValue(
         *         "user123", "stats", "login_count", 1, Durability.SKIP_WAL);
         * }</pre>
         *
         * @param rowKey the row key (converted via {@link HBaseExecutor#toRowKeyBytes(Object)})
         * @param family the column family name (converted via {@link HBaseExecutor#toFamilyQualifierBytes(String)})
         * @param qualifier the column qualifier name (converted via {@link HBaseExecutor#toFamilyQualifierBytes(String)})
         * @param amount the amount to add (negative values decrement)
         * @param durability the durability level to use for the WAL write
         * @return the value of the column after the increment
         * @throws IllegalArgumentException if {@code rowKey} is an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}), or this mapper's table name violates HBase's namespace or table-qualifier
         *         naming rules
         * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}, including when HBase
         *         rejects a null row key or family
         * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
         * @see Durability
         */
        public long incrementColumnValue(final Object rowKey, final String family, final String qualifier, final long amount, final Durability durability)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.incrementColumnValue(tableName, rowKey, family, qualifier, amount, durability);
        }

        /**
         * Byte-array variant of {@link #incrementColumnValue(Object, String, String, long)} on
         * this mapper's table.
         *
         * <p>The cell must hold an 8-byte long counter, not the decimal text {@code put} and entity mapping write for a number
         * (see {@link HBaseExecutor#increment(String, Increment)}).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * long newValue = mapper.incrementColumnValue(
         *         "user123", Bytes.toBytes("stats"), Bytes.toBytes("login_count"), 1);
         * }</pre>
         *
         * @param rowKey the row key (converted via {@link HBaseExecutor#toRowKeyBytes(Object)})
         * @param family the column family bytes (used as-is)
         * @param qualifier the column qualifier bytes (used as-is)
         * @param amount the amount to add (negative values decrement)
         * @return the value of the column after the increment
         * @throws IllegalArgumentException if {@code rowKey} is an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}), or this mapper's table name violates HBase's namespace or table-qualifier
         *         naming rules
         * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}, including when HBase
         *         rejects a null row key or family
         * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
         */
        public long incrementColumnValue(final Object rowKey, final byte[] family, final byte[] qualifier, final long amount)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.incrementColumnValue(tableName, rowKey, family, qualifier, amount);
        }

        /**
         * Byte-array variant of {@link #incrementColumnValue(Object, String, String, long, Durability)}
         * on this mapper's table.
         *
         * <p>The cell must hold an 8-byte long counter, not the decimal text {@code put} and entity mapping write for a number
         * (see {@link HBaseExecutor#increment(String, Increment)}).</p>
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * long newValue = mapper.incrementColumnValue(
         *         "user123", Bytes.toBytes("stats"), Bytes.toBytes("login_count"),
         *         1, Durability.SKIP_WAL);
         * }</pre>
         *
         * @param rowKey the row key (converted via {@link HBaseExecutor#toRowKeyBytes(Object)})
         * @param family the column family bytes (used as-is)
         * @param qualifier the column qualifier bytes (used as-is)
         * @param amount the amount to add (negative values decrement)
         * @param durability the durability level to use for the WAL write
         * @return the value of the column after the increment
         * @throws IllegalArgumentException if {@code rowKey} is an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}), or this mapper's table name violates HBase's namespace or table-qualifier
         *         naming rules
         * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}, including when HBase
         *         rejects a null row key or family
         * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
         * @see Durability
         */
        public long incrementColumnValue(final Object rowKey, final byte[] family, final byte[] qualifier, final long amount, final Durability durability)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.incrementColumnValue(tableName, rowKey, family, qualifier, amount, durability);
        }

        /**
         * Returns a {@link CoprocessorRpcChannel} for the region hosting {@code rowKey} on this
         * mapper's table.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * CoprocessorRpcChannel channel = mapper.coprocessorService("user123");
         * MyService.BlockingInterface stub = MyService.newBlockingStub(channel);
         * MyResponse response = stub.myMethod(null, request);
         * }</pre>
         *
         * @param rowKey the row key identifying the target region (converted via {@link HBaseExecutor#toRowKeyBytes(Object)})
         * @return a CoprocessorRpcChannel pointed at the region hosting {@code rowKey}
         * @throws IllegalArgumentException if {@code rowKey} is an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}), or this mapper's table name violates HBase's namespace or table-qualifier
         *         naming rules
         * @throws UncheckedIOException if acquiring the table fails with an {@link IOException}
         * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
         * @see CoprocessorRpcChannel
         */
        public CoprocessorRpcChannel coprocessorService(final Object rowKey) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.coprocessorService(tableName, rowKey);
        }

        /**
         * Invokes a coprocessor {@link Service} on every region from the region containing
         * {@code startRowKey} through the region containing {@code endRowKey}, inclusive, and
         * returns the per-region results.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<byte[], Long> counts = mapper.coprocessorService(
         *         MyService.class, "user_a", "user_z",
         *         instance -> instance.countRows());
         * // one entry per selected region from user_a through user_z, inclusive
         * }</pre>
         *
         * @param <S> the service type
         * @param <R> the result type
         * @param service the service interface class
         * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
         * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
         * @param callable the callable to execute on each region
         * @return a map from region name bytes to the result returned by {@code callable} for that region
         * @throws IllegalArgumentException if {@code callable} is {@code null}, or {@code startRowKey} or {@code endRowKey} is an HBase operation or
         *         {@code Any*} wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}); also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
         * @throws RuntimeException if converting a row-range boundary to bytes fails, or the coprocessor invocation throws a
         *         non-{@link IOException}, non-{@link Error} throwable (wrapped via
         *         {@code ExceptionUtil.toRuntimeException})
         * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
         * @see Service
         * @see Batch.Call
         */
        public <S extends Service, R> Map<byte[], R> coprocessorService(final Class<S> service, final Object startRowKey, final Object endRowKey,
                final Batch.Call<S, R> callable) throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
            return hbaseExecutor.coprocessorService(tableName, service, startRowKey, endRowKey, callable);
        }

        /**
         * Invokes a coprocessor {@link Service} on every region from the region containing
         * {@code startRowKey} through the region containing {@code endRowKey}, inclusive,
         * delivering each per-region result to {@code callback} as it becomes available.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * mapper.coprocessorService(
         *         MyService.class, "user_a", "user_z",
         *         instance -> instance.countRows(),
         *         (region, row, count) -> total.addAndGet(count));   // callback runs per region
         * }</pre>
         *
         * @param <S> the service type
         * @param <R> the result type
         * @param service the service interface class
         * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
         * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
         * @param callable the callable to execute on each region
         * @param callback the callback to receive results from each region
         * @throws IllegalArgumentException if {@code callable} or {@code callback} is {@code null}, or {@code startRowKey} or {@code endRowKey} is
         *         an HBase operation or {@code Any*} wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}); also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
         * @throws Exception if converting a row-range boundary to bytes or invoking the coprocessor throws a non-{@link IOException},
         *         non-{@link Error} throwable: it is rethrown as-is if it is
         *         already an {@link Exception}, otherwise wrapped in a new {@link Exception} (an {@link Error} is always rethrown unchanged)
         * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
         * @see Service
         * @see Batch.Call
         * @see Batch.Callback
         */
        public <S extends Service, R> void coprocessorService(final Class<S> service, final Object startRowKey, final Object endRowKey,
                final Batch.Call<S, R> callable, final Batch.Callback<R> callback) throws IllegalArgumentException, UncheckedIOException, Exception, Error {
            hbaseExecutor.coprocessorService(tableName, service, startRowKey, endRowKey, callable, callback);
        }

        /**
         * Executes a batch coprocessor service call against a range of rows and returns results.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * Map<byte[], MyResponse> responses = mapper.batchCoprocessorService(
         *         MyService.getDescriptor().findMethodByName("count"),
         *         MyRequest.getDefaultInstance(),
         *         "user_a", "user_z",
         *         MyResponse.getDefaultInstance());
         * // one entry per selected region from user_a through user_z, inclusive
         * }</pre>
         *
         * @param <R> the response message type
         * @param methodDescriptor the Protocol Buffers method descriptor
         * @param request the Protocol Buffers request message
         * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
         * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
         * @param responsePrototype the prototype for the response message
         * @return a map of region names to their corresponding response messages
         * @throws IllegalArgumentException if {@code startRowKey} or {@code endRowKey} is an HBase operation or {@code Any*} wrapper (see
         *         {@link HBaseExecutor#toRowKeyBytes(Object)}), or this mapper's table name violates HBase's namespace or table-qualifier
         *         naming rules
         * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
         * @throws Exception if converting a row-range boundary to bytes or invoking the coprocessor throws a throwable other than
         *         {@link IOException} or {@link Error}: it is rethrown as-is if it is
         *         already an {@link Exception}, otherwise wrapped in a new {@link Exception} (an {@link Error} is always rethrown unchanged)
         * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
         * @see Message
         * @see Descriptors.MethodDescriptor
         */
        public <R extends Message> Map<byte[], R> batchCoprocessorService(final Descriptors.MethodDescriptor methodDescriptor, final Message request,
                final Object startRowKey, final Object endRowKey, final R responsePrototype)
                throws IllegalArgumentException, UncheckedIOException, Exception, Error {
            return hbaseExecutor.batchCoprocessorService(tableName, methodDescriptor, request, startRowKey, endRowKey, responsePrototype);
        }

        /**
         * Executes a batch coprocessor service call against a range of rows with a callback for results.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * mapper.batchCoprocessorService(
         *         MyService.getDescriptor().findMethodByName("count"),
         *         MyRequest.getDefaultInstance(),
         *         "user_a", "user_z",
         *         MyResponse.getDefaultInstance(),
         *         (region, row, response) -> total.addAndGet(response.getCount()));   // callback runs per region
         * }</pre>
         *
         * @param <R> the response message type
         * @param methodDescriptor the Protocol Buffers method descriptor
         * @param request the Protocol Buffers request message
         * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
         * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
         * @param responsePrototype the prototype for the response message
         * @param callback the callback to receive response messages from each region
         * @throws IllegalArgumentException if {@code callback} is {@code null}, or {@code startRowKey} or {@code endRowKey} is an HBase operation or
         *         {@code Any*} wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}); also
         *         if this mapper's table name violates HBase's namespace or table-qualifier naming rules
         * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
         * @throws Exception if converting a row-range boundary to bytes or invoking the coprocessor throws a throwable other than
         *         {@link IOException} or {@link Error}: it is rethrown as-is if it is
         *         already an {@link Exception}, otherwise wrapped in a new {@link Exception} (an {@link Error} is always rethrown unchanged)
         * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
         * @see Message
         * @see Descriptors.MethodDescriptor
         * @see Batch.Callback
         */
        public <R extends Message> void batchCoprocessorService(final Descriptors.MethodDescriptor methodDescriptor, final Message request,
                final Object startRowKey, final Object endRowKey, final R responsePrototype, final Batch.Callback<R> callback)
                throws IllegalArgumentException, UncheckedIOException, Exception, Error {
            hbaseExecutor.batchCoprocessorService(tableName, methodDescriptor, request, startRowKey, endRowKey, responsePrototype, callback);
        }
    }
}
