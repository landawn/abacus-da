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

import static com.landawn.abacus.da.ValueWrappers.isObjectWrapperClass;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.GenericArrayType;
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
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collection;
import java.util.Comparator;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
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
import com.landawn.abacus.da.ContainerTypes;
import com.landawn.abacus.da.NumberText;
import com.landawn.abacus.da.RowContainers;
import com.landawn.abacus.da.TypedJson;
import com.landawn.abacus.da.ValueWrappers;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.logging.Logger;
import com.landawn.abacus.logging.LoggerFactory;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.type.EnumType;
import com.landawn.abacus.type.JSONType;
import com.landawn.abacus.type.ObjectType;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.type.TypeFactory;
import com.landawn.abacus.type.XMLType;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.ExceptionUtil;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.IOUtil;
import com.landawn.abacus.util.Multimap;
import com.landawn.abacus.util.Multiset;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.Strings;
import com.landawn.abacus.util.Throwables;
import com.landawn.abacus.util.Triple;
import com.landawn.abacus.util.Tuple;
import com.landawn.abacus.util.Tuple.Tuple2;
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
 * <p>Overloads that take raw {@code byte[]} pass the bytes through unchanged. Overloads that accept {@code Object} row keys
 * and values, or {@link String} column families and qualifiers, convert them:</p>
 * <ul>
 *   <li>a {@code byte[]} is used as is, without a copy;</li>
 *   <li>the remaining bytes of a {@link ByteBuffer} are copied without changing its position;</li>
 *   <li>a {@code String} is encoded with {@link Bytes#toBytes(String)};</li>
 *   <li>a present value wrapper ({@code java.util.Optional}, {@code u.Optional}, {@code u.Nullable} or {@link Holder}, also
 *       nested) converts as the value it holds. A cycle through a mutable {@link Holder} is rejected with
 *       {@link IllegalArgumentException};</li>
 *   <li>any other object is encoded from its {@code N.stringOf} text.</li>
 * </ul>
 * <p>An HBase operation or {@code Any*} wrapper passed as a row key, or a collection or array of them, is rejected with
 * {@link IllegalArgumentException}: it is not a row-key value. A collection key is validated and captured in encounter order in a single pass.</p>
 *
 * <p>Cells declared as {@link Number}, including values inside JSON beans and containers, retain decimal
 * digits that would be lost by conversion to a double. Scalar {@code Number} keys and cells also accept
 * the stored forms of fractions, {@code NaN}, {@code Infinity} and {@code -Infinity}.
 * A serialized {@code HBaseColumn<Number>} also retains its embedded timestamp and numeric payload,
 * including when it is the value of another versioned column.
 * JSON cells use the element and key types inherited
 * by collection and map subclasses. A JSON map with distinct names that convert to one key is rejected.</p>
 *
 * <p>An {@code Instant}, {@code ZonedDateTime} or {@code OffsetDateTime} inside a JSON cell or key (an element of a collection,
 * map or array, or a property of a bean stored in one cell) is written as epoch milliseconds: digits below a millisecond
 * are lost, and a {@code ZonedDateTime} or {@code OffsetDateTime} reads back in the JVM's default time zone. The same value as
 * a plain, versioned or flattened nested property keeps its full precision and zone. Store it as a {@code String} where a
 * container must preserve them.</p>
 *
 * <p>The row-key getter on the completed entity must reproduce its stored bytes. This includes changes
 * made by a setter, constructor or builder. Structured keys retain declared generic types,
 * the encounter order of ordinary {@code Map} and {@code Set} interfaces, and the scale of decimal
 * {@code Number} values. A spelling that the declared type cannot preserve, such as {@code "0012"} for
 * a {@code Long}, an uppercase UUID or noncanonical JSON, fails the read so that writing or deleting
 * the entity cannot address another row. Use a {@code String} for arbitrary UTF-8 text and {@code byte[]}
 * or {@link ByteBuffer} for arbitrary bytes.</p>
 *
 * <h3>Wrapped binary cells</h3>
 * <p>A wrapped {@code byte[]} or {@code ByteBuffer} is stored as its raw bytes. Versions before 2.9.4 stored a wrapped
 * {@code byte[]} as its text ({@code "[1, -2]"}) and a wrapped {@code ByteBuffer} as no bytes.</p>
 *
 * <p><b>Reading:</b> a cell of a property typed as a wrapper of {@code byte[]} (plain, nested-bean, versioned or generic)
 * whose bytes are exactly that text form is decoded from the text, once: the decoded array is the value. An empty cell
 * reads as an empty inner wrapper.</p>
 *
 * <p><b>Writing:</b> so that every array still round-trips, an array whose raw bytes would be read as something else is
 * written <i>escaped</i>, in the text form of its bytes. No two distinct arrays share a cell, and every other array is stored
 * as its raw bytes. A raw HBase client, or a bare {@code byte[]} property mapped to the same column, sees the text form for
 * these values:</p>
 * <ul>
 *   <li>an empty array is the cell {@code "[]"};</li>
 *   <li>an array holding the two ASCII bytes {@code "[]"} is the cell {@code "[91, 93]"};</li>
 *   <li>an array holding the six bytes of {@code "[1, 2]"} is the cell {@code "[91, 49, 44, 32, 50, 93]"}.</li>
 * </ul>
 *
 * <p>The escape follows the type the cell is read back as. It applies to an entity property declared as a wrapper of
 * {@code byte[]} ({@code AnyPut.create}, the mapper), and to an {@code Object} value passed without a declared type
 * ({@code AnyPut.addColumn(family, qualifier, value)}, {@code AnyPut.has}) that is a wrapper holding a {@code byte[]}; such a
 * cell is meant to be read by a wrapper-of-{@code byte[]} property. Nothing else is escaped:</p>
 * <ul>
 *   <li>a bare {@code byte[]} or {@code ByteBuffer}, a wrapped {@code ByteBuffer}, an attribute or a row key;</li>
 *   <li>a value that is not a whole cell: {@code AnyAppend.addColumn(family, qualifier, value)} appends the raw bytes of a
 *       wrapped array, a fragment that the server concatenates onto the cell (a wrapped empty array appends no bytes), and
 *       {@code has} on an {@code AnyAppend}, {@code AnyIncrement} or {@code AnyDelete} compares them raw;</li>
 *   <li>an entity property whose wrapper has no binary element type ({@code Optional<Object>}, a raw {@code Optional}) but
 *       holds a {@code byte[]}: it is written raw, an empty array as an empty cell, and reads back as an {@code Optional<String>} of
 *       the bytes, like a bare {@code Object} property holding a {@code byte[]}.</li>
 * </ul>
 *
 * <p><b>Versioned properties of generic beans:</b> versions before 2.9.4 stored such a property (the {@code T value} of a
 * {@code Box<List<HBaseColumn<Optional<byte[]>>>>}, or of the single-{@code HBaseColumn} or {@code Map} form) as <i>one</i> text
 * cell at the put's timestamp holding all its versions: {@code ["5:[1, 2]", "3:[3]"]}, or for a {@code Map} a JSON object keyed
 * by the text of its keys, {@code {"a": "5:[1, 2]"}}.</p>
 * <ul>
 *   <li>When the value type is a wrapper of {@code byte[]}, a cell that is exactly such text still reads as those versions, and
 *       a version of an entity property whose array is itself exactly such text is written escaped in the same way. The cell
 *       {@code "[]"} is one version holding an empty array, not an empty collection.</li>
 *   <li>A version without a value has two spellings. {@code "3:null"}, which abacus-common up to 7.8.7 wrote for an empty
 *       wrapper and for a {@code null} value alike, reads as a version holding an empty wrapper. The reserved marker of later
 *       versions distinguishes them: {@code "3:\~abacus-hbase-column:v1~R"} is an empty wrapper and {@code ...~N} a
 *       {@code null} value.</li>
 *   <li>When the value type is a bare {@code byte[]} or {@code ByteBuffer}, or a wrapper of {@code ByteBuffer}, its cells are
 *       never escaped, so such text cannot be told from a value. It reads as one version holding the cell's bytes at the
 *       cell's timestamp. (For a wrapper of {@code ByteBuffer} the text holds no values anyway, only versions:
 *       {@code ["5:", "3:"]}.)</li>
 * </ul>
 *
 * <h3>Wrapped row keys</h3>
 * <ul>
 *   <li>A row-key property typed as a wrapper is read as its declared element type, like a bare key of that type. A row that
 *       does not parse as that type (row {@code "abc"} for an {@code Optional<Long>} key) fails to read with the element type's
 *       conversion exception.</li>
 *   <li>Row keys are never escaped or decoded from the text form. A wrapper of {@code byte[]} (any nesting) reads the row's raw
 *       bytes, so writing the entity back ({@code AnyPut.create(entity)}, the mapper's put and delete) addresses the row it was
 *       read from. A row written as the text {@code "[1, -2]"} reads back as the seven bytes of that text.</li>
 *   <li>A row keyed by a wrapped {@code byte[]} under a version before 2.9.4 must be looked up by that text key, for example
 *       {@code Bytes.toBytes("[1, -2]")}.</li>
 *   <li>A wrapped empty {@code byte[]} or {@code ByteBuffer} is treated like a bare empty {@code byte[]} (HBase has no empty
 *       row key): every operation that builds a {@code Get}, {@code Put}, {@code Delete}, {@code Increment}, {@code Append} or
 *       {@code RowMutations} rejects it with {@link IllegalArgumentException}, as does {@code incrementColumnValue}. The
 *       coprocessor row arguments pass it to the HBase client unchanged.</li>
 * </ul>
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
 *     @Column(name = "guid")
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
 * ({@code Optional}, {@code u.Optional}, {@code u.Nullable}, {@code Holder}, also nested) of one, are stored as raw bytes, except
 * for the few wrapped arrays described under "Wrapped binary cells" above.</p>
 *
 * <p><b>Versioned properties:</b> an {@link HBaseColumn} property reads the latest version of its cell, a
 * {@code Collection<HBaseColumn<T>>} property every version, and a {@code Map<K, HBaseColumn<T>>} property every version under
 * a key made from it. When a timestamp occurs more than once, the last value encountered wins, both within a legacy
 * collection cell and across cells. The declared key type {@code K} of a map decides what its versions (cell timestamps, in
 * epoch milliseconds) become:</p>
 * <ul>
 *   <li>{@code Long}, {@code Object}, {@code Number} and any other type a {@code Long} is an instance of keep the
 *       {@code Long};</li>
 *   <li>{@code String} or {@code CharSequence} gets its decimal text;</li>
 *   <li>{@code BigInteger} and {@code BigDecimal} get the same number;</li>
 *   <li>{@code Integer}, {@code Short}, {@code Byte}, {@code Double} and {@code Float} get the same number, and a version that
 *       the type cannot hold exactly fails the read with {@link IllegalArgumentException} (two versions never share a
 *       key);</li>
 *   <li>{@code java.util.Date}, {@code java.sql.Date}, {@code java.sql.Time}, {@code java.sql.Timestamp}, {@code Instant},
 *       {@code Calendar}/{@code GregorianCalendar}, {@code ZonedDateTime}, {@code OffsetDateTime} and {@code LocalDateTime} get
 *       the instant of those milliseconds (in UTC where the type has a zone or none);</li>
 *   <li>any other key type fails the read of such a cell with {@link IllegalArgumentException} naming the property and its key
 *       type.</li>
 * </ul>
 * <p>A {@code TreeMap}, {@code SortedMap}, {@code NavigableMap}, {@code ConcurrentSkipListMap},
 * {@code ConcurrentNavigableMap}, {@code ImmutableSortedMap} or {@code ImmutableNavigableMap} property keeps its entries in
 * version order, also with {@code String} or {@code CharSequence} keys (ordered by the number they spell).</p>
 *
 * <p>When such a map is written ({@code AnyPut.create}, the mapper's {@code put}), its keys are ignored: each value is written
 * at its own {@code version()}. The writer applies the same rules, so it never writes a row it cannot read back. Before
 * anything is sent it rejects, with the same {@link IllegalArgumentException}, a value whose version the key type cannot hold,
 * every value of an unsupported key type, and a value left to the server ({@code HBaseColumn.valueOf(value)} without a version,
 * stored at the current time) under an {@code Integer}, {@code Short}, {@code Byte} or {@code Float} key, which cannot hold a
 * current timestamp. Versions before 2.9.4 read every such map with {@code Long} keys and wrote any, so a row they stored for a
 * property with another key type may now fail to read. Declare such a property with {@code Long} (or {@code Object} or
 * {@code Number}) keys to read it.</p>
 *
 * <p>Version expansion requires an explicit {@code HBaseColumn<T>} element or value argument on the property
 * and that type as the actual element or value. A field declared as {@code History} where
 * {@code History extends ArrayList<HBaseColumn<Integer>>} keeps its existing single JSON cell, as does a
 * subclass that inherits a fixed map value type. Declare
 * {@code List<HBaseColumn<Integer>>} on the field to store one cell per version.</p>
 *
 * <p><b>Legacy single-cell versions with text-accepting value types:</b> a generic versioned property whose earlier
 * writer stored the whole property as one text cell at the put's timestamp cannot be told apart from one version
 * whose value is that text when its value type accepts any text ({@code String}, {@code Object}):
 * {@code ["321:v", "300:n"]} is both the earlier cell for two versions and a valid value of one
 * {@code HBaseColumn<String>}. Such a cell is read as one version at the cell's timestamp holding the whole text, so
 * the embedded versions are not recovered. Other value types that reject the text still fall back to the legacy
 * decoding and receive the embedded versions separately.</p>
 *
 * <h2>Asynchronous access</h2>
 * <p>{@link #async()} exposes an {@link AsyncHBaseExecutor} that wraps the same operations
 * in {@link com.landawn.abacus.util.ContinuableFuture} return values, submitting them to
 * the {@link AsyncExecutor} supplied at construction (or the shared default async executor).</p>
 *
 * <h2>Scan streams</h2>
 * <p>{@code scan(...)} returns a lazy {@link Stream} that opens the underlying
 * {@link Table} and {@link ResultScanner} only when iteration begins; both are closed
 * when the stream is closed. Always consume scan streams inside a try-with-resources
 * block to avoid leaking the table or scanner.</p>
 *
 * <h2>Basic usage</h2>
 * <pre>{@code
 * try (HBaseExecutor executor = new HBaseExecutor(connection)) {
 *     boolean exists = executor.exists("users", AnyGet.of("user123"));
 *     Result result  = executor.get("users", AnyGet.of("user123"));
 *     executor.put("users", AnyPut.of("user123").addColumn("info", "name", "John"));
 *
 *     // User is a JavaBean annotated with @Table(name = "users") and one @Id property.
 *     HBaseMapper<User, String> mapper = executor.mapper(User.class);
 *     User user = mapper.get("user123");
 *     if (user != null) {
 *         mapper.put(user);
 *     }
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
public final class HBaseExecutor implements AutoCloseable {

    static {
        final BiFunction<Result, Class<?>, Object> converter = HBaseExecutor::toValue;

        N.registerConverter(Result.class, converter);
    }

    private static final Logger logger = LoggerFactory.getLogger(HBaseExecutor.class);

    /** The empty-string column qualifier used for properties stored directly under a column family without a qualifier. */
    static final String EMPTY_QUALIFIER = Strings.EMPTY;

    // Lazily initialized on first single-argument HBaseExecutor(Connection) construction so
    // static-helper callers and custom-AsyncExecutor callers do not allocate the default pool.
    // Core pool is max(64, IOUtil.CPU_CORES * 8); max pool is max(128, IOUtil.CPU_CORES * 16)
    // with 180s keep-alive (AsyncExecutor uses an unbounded queue, so core threads bound concurrency).
    // Never shut down by close().
    private static final class DefaultAsyncExecutorHolder {
        static final AsyncExecutor INSTANCE = new AsyncExecutor(//
                N.max(64, IOUtil.CPU_CORES * 8), // coreThreadPoolSize
                N.max(128, IOUtil.CPU_CORES * 16), // maxThreadPoolSize
                180L, TimeUnit.SECONDS);
    }

    static AsyncExecutor defaultAsyncExecutor() {
        return DefaultAsyncExecutorHolder.INSTANCE;
    }

    // This cache must not pin a class loader after its entities are unloaded.
    private static final ClassValue<EntityMapping> MAPPINGS = new ClassValue<>() {
        @Override
        protected EntityMapping computeValue(final Class<?> type) {
            return new EntityMapping();
        }
    };

    private static final NamingPolicy[] NAMING_POLICIES = NamingPolicy.values();

    // See cellCodecOf. Asked once per written cell, while the answer takes a walk of the type and a lookup by class.
    private static final ContainerTypes.Cache<Type<?>, CellCodec> CELL_CODECS = new ContainerTypes.Cache<>();
    private static final Type<?> DEFAULT_TEXT = N.typeOf(Object.class);

    private static final class EntityMapping {
        final Map<NamingPolicy, Map<String, WriteColumn>> writeColumns = new ConcurrentHashMap<>();
        volatile Map<String, String> nestedNames;
        volatile RowKey rowKey;

        synchronized RowKey setRowKey(final PropInfo property, final boolean explicit) {
            // Discovery runs outside the monitor. A registration made during discovery must
            // win, including when discovery found no conventional key at all.
            if (explicit || rowKey == null) {
                rowKey = new RowKey(property);
            }
            return rowKey;
        }
    }

    // A null RowKey means discovery has not run. A null setter means it found no key.
    // Each registration owns its read mapping, so an older lookup can finish building
    // columns without publishing stale metadata to a reader using the new key.
    private static final class RowKey {
        final String name;
        final Method getter;
        final Method setter;
        private volatile RowMapperMeta<?> reader;

        RowKey(final PropInfo property) {
            name = property == null ? null : property.name;
            getter = property == null ? null : property.getMethod;
            setter = property == null ? null : property.setMethod;
        }

        <T> RowMapperMeta<T> reader(final Type<T> type, final BeanInfo entityInfo) {
            final RowMapperMeta<?> cached = reader;
            if (cached != null && cached.type == type && cached.entityInfo == entityInfo) {
                // A metadata entry retains the very Type<T> it was built for. Identity also checks
                // the generic binding, which cannot be checked by a raw RowMapperMeta.class.cast.
                @SuppressWarnings("unchecked")
                final RowMapperMeta<T> match = (RowMapperMeta<T>) cached;
                return match;
            }

            final PropInfo key = name == null ? null : ContainerTypes.boundedProperty(entityInfo, entityInfo.getPropInfo(name));
            final RowMapperMeta<T> result = new RowMapperMeta<>(type, entityInfo, null, key, key == null ? null : CellDecoder.of(getRowKeyType(key)),
                    buildReadFamilies(entityInfo, setter));
            reader = result;
            return result;
        }
    }

    // Exactly one of column and nested is set. nested: the property is a bean flattened into the columns of its family.
    private record ReadColumn(PropInfo property, PropertyColumn column, NestedBean nested, boolean contested) {
        static ReadColumn of(final BeanInfo entityInfo, final PropInfo property) {
            final PropInfo bounded = ContainerTypes.boundedProperty(entityInfo, property);
            return property.columnName.isEmpty() && property.jsonXmlType.isBean() ? new ReadColumn(property, null, new NestedBean(bounded), false)
                    : new ReadColumn(property, new PropertyColumn(entityInfo, bounded), null, false);
        }

        ReadColumn asContested() {
            return new ReadColumn(property, column, nested, true);
        }

        boolean flattened() {
            return nested != null;
        }

        boolean acceptsNested(final String qualifier) {
            return !qualifier.isEmpty() && flattened() && nestedNames(property.jsonXmlType.javaType()).containsKey(qualifier);
        }
    }

    // What the cells of one property are decoded as, resolved once per mapper instead of once per cell. There is one instance
    // per property of a bean, whatever the number of its aliases, so BeanCells groups the cells of a row by identity.
    private static final class PropertyColumn {
        final PropInfo property;
        final boolean writable;
        // For an HBaseColumn property or a collection or map of them: decodes the value of one version.
        final CellDecoder<?> decoder;
        final boolean versioned;
        // Whether every version is kept (a collection or map), not only the newest one.
        final boolean multiVersion;
        final Type<?> legacyType;
        final VersionKeyKind keyKind;

        PropertyColumn(final BeanInfo beanInfo, final PropInfo property) {
            final Type<?> type = property.jsonXmlType;
            final Type<?> valueType = versionedValueType(type);
            this.property = property;
            writable = !property.isSkippedOnWrite();
            versioned = valueType != null;
            multiVersion = versioned && type.javaType() != HBaseColumn.class;
            decoder = versioned ? CellDecoder.of(valueType) : CellDecoder.of(type);
            legacyType = versioned ? legacyVersionedType(beanInfo, property) : null;
            keyKind = multiVersion && type.isMap() ? versionKeyKindOf(versionKeyClass(property)) : null;
        }

        Object decode(final Cell cell) {
            return versioned ? decodeVersionedCell(cell, decoder, legacyType) : decoder.decode(cell);
        }
    }

    // A bean property flattened into its own family, with the columns of its properties.
    private static final class NestedBean {
        final PropInfo property;
        final BeanInfo beanInfo;
        private final Map<String, PropertyColumn> columns; // by property name
        private final Map<String, String> names; // property name by qualifier

        NestedBean(final PropInfo property) {
            final Class<?> beanClass = property.jsonXmlType.javaType();
            this.property = property;
            beanInfo = getNestedBeanInfo(property, beanClass);
            names = nestedNames(beanClass);
            columns = HashMap.newHashMap(beanInfo.propInfoList.size());
            for (final PropInfo field : beanInfo.propInfoList) {
                columns.put(field.name, new PropertyColumn(beanInfo, ContainerTypes.boundedProperty(beanInfo, field)));
            }
        }

        PropertyColumn resolve(final String qualifier) {
            final String name = names.get(qualifier);
            if (name != null) {
                return columns.get(name);
            }
            // The bean metadata also knows aliases and other spellings of its property names.
            final PropInfo field = beanInfo.getPropInfo(qualifier);
            return field == null ? null : columns.get(field.name);
        }
    }

    // How the bytes of a cell or a row key become a T. The checks walk wrapper levels and type flags, so a mapper makes them once.
    // wrapped: the class of the value inside a declared wrapper, otherwise null.
    private record CellDecoder<T>(Type<T> type, boolean binary, boolean number, boolean structured, Class<?> wrapped) {
        static <T> CellDecoder<T> of(final Type<T> type) {
            final Class<?> cls = type.javaType();
            final Class<?> leaf = valueClass(type);
            final boolean wrapper = isObjectWrapperClass(cls);
            return new CellDecoder<>(
                    type, leaf == byte[].class || leaf == ByteBuffer.class, leaf == Number.class, type.isBean() || type.isMap() || type.isCollection()
                            || cls == Iterable.class || type.isObjectArray() || cls == HBaseColumn.class || wrapper,
                    wrapper && !isObjectWrapperClass(leaf) ? leaf : null);
        }

        T decode(final Cell cell) {
            // For off-heap cells getValueArray() already copies the payload. Clone binary values directly from
            // the cell so we only allocate the detached array returned to the caller.
            return binary ? type.javaType().cast(toBinaryValue(type, CellUtil.cloneValue(cell), true)) : decodeText(getValueString(cell), false);
        }

        T decodeText(final String text, final boolean rowKey) {
            if (number) {
                return type.javaType().cast(rowKey ? TypedJson.readExact(text, type) : wrapValue(type, NumberText.parseStored(text)));
            } else if (structured) {
                // Cell text comes from the value codec, including its non-finite number spellings. Only
                // row keys require every numeric token and the original encounter order on re-encoding.
                final Object value = rowKey ? TypedJson.readExact(text, type) : TypedJson.readStored(text, type);
                if (wrapped != null) {
                    checkDecoded(ValueWrappers.unwrap(value), wrapped);
                }
                return type.javaType().cast(value);
            } else {
                final T value = type.valueOf(text);
                checkDecoded(value, type.javaType());
                return value;
            }
        }

        // The Type of a class without a text codec, such as Year, returns the text itself from valueOf. Unchecked, a
        // HBaseColumn<Year> would hold that String and fail with a ClassCastException wherever its value is used.
        private static void checkDecoded(final Object value, final Class<?> expected) {
            // A primitive target such as int.class receives a boxed value, which is no instance of its class token.
            if (value != null && !expected.isPrimitive() && !expected.isInstance(value)) {
                throw new IllegalArgumentException("Conversion returned " + value.getClass().getName() + " for " + expected.getTypeName());
            }
        }
    }

    private record ReadFamily(Map<String, ReadColumn> fields, ReadColumn fallback) {
        ReadColumn resolve(final String qualifier) {
            return fields.getOrDefault(qualifier, fallback);
        }
    }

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
     * using the lazily initialized shared default {@link AsyncExecutor} for async operations.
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
     * // Register the connection first so it closes even if getAdmin() fails.
     * try (Connection conn = ConnectionFactory.createConnection(config);
     *         HBaseExecutor executor = new HBaseExecutor(conn)) {
     *     Result result = executor.get("users", AnyGet.of("user123"));
     * }
     * }</pre>
     *
     * @param conn the HBase connection to use for database operations
     * @throws IllegalArgumentException if {@code conn} is {@code null}
     * @throws UncheckedIOException if obtaining the {@link Admin} interface from the
     *         connection fails with an {@link IOException}
     */
    public HBaseExecutor(final Connection conn) throws IllegalArgumentException, UncheckedIOException {
        this(conn, defaultAsyncExecutor());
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
     * try (Connection conn = ConnectionFactory.createConnection(HBaseConfiguration.create());
     *         HBaseExecutor executor = new HBaseExecutor(conn, sharedPool)) {
     *     Result result = executor.async().get("users", AnyGet.of("user123")).get();
     * } finally {
     *     sharedPool.shutdown(); // The caller owns the pool.
     * }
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
     * (or the shared default async executor) and returns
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
     * <p>The setter of the registered property receives the row key when reading an entity.
     * Registering a key invalidates the read mapping, since a key property no longer writes
     * a cell. The family and qualifier names themselves are independent of the key.</p>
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
     *         {@code rowKeyPropertyName}, its constructor or builder cannot receive the key, or if the property is
     *         an {@link HBaseColumn} or has one as its element or value type. This includes collection and map
     *         subclasses that bind these types in their generic superclasses.
     * @see com.landawn.abacus.annotation.Id
     * @deprecated Annotate the row-key field with {@code @Id} instead.
     */
    @Deprecated
    public static void registerRowKeyProperty(final Class<?> cls, final String rowKeyPropertyName) throws IllegalArgumentException {
        N.checkArgNotNull(cls, cs.cls);
        N.checkArgNotNull(rowKeyPropertyName, cs.rowKeyPropertyName);

        MAPPINGS.get(cls).setRowKey(resolveRowKeyProperty(cls, rowKeyPropertyName), true);
    }

    private static PropInfo resolveRowKeyProperty(final Class<?> cls, final String rowKeyPropertyName) {
        if (Beans.getPropGetter(cls, rowKeyPropertyName) == null || Beans.getPropSetter(cls, rowKeyPropertyName) == null) {
            throw new IllegalArgumentException("The specified class: " + ClassUtil.getCanonicalClassName(cls)
                    + " doesn't have getter or setter method for the specified row key property: " + rowKeyPropertyName);
        }

        final BeanInfo entityInfo = ContainerTypes.beanInfo(N.typeOf(cls));
        final PropInfo rowKeyPropInfo = ContainerTypes.boundedProperty(entityInfo, entityInfo.getPropInfo(rowKeyPropertyName));
        if (rowKeyPropInfo == null || rowKeyPropInfo.getMethod == null || rowKeyPropInfo.setMethod == null || rowKeyPropInfo.isSkippedOnWrite()) {
            throw new IllegalArgumentException("No writable row key property '" + rowKeyPropertyName + "' on " + ClassUtil.getCanonicalClassName(cls));
        }
        final Method setMethod = rowKeyPropInfo.setMethod;

        final Type<?> keyType = rowKeyPropInfo.type;
        final List<Type<?>> arguments = keyType.isMap() || keyType.isCollection() ? ContainerTypes.arguments(keyType) : keyType.parameterTypes();
        if (HBaseColumn.class.equals(rowKeyPropInfo.clazz)
                || (arguments.size() == 1 || arguments.size() == 2) && arguments.getLast().javaType() == HBaseColumn.class) {
            throw new IllegalArgumentException(
                    "Unsupported row key property type: " + setMethod.toGenericString() + ". Row key property type cannot be HBaseColumn");
        }

        return rowKeyPropInfo;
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
    static Method getRowKeySetMethod(final Class<?> targetType) throws IllegalArgumentException {
        N.checkArgNotNull(targetType, cs.targetType);

        return resolveRowKey(targetType).setter;
    }

    // A property-name lookup can read the field directly. A put, a delete and the completed
    // bean's key check must all invoke the same getter, including for a builder's setter.
    static Method getRowKeyGetMethod(final Class<?> targetType) {
        return resolveRowKey(targetType).getter;
    }

    private static RowKey resolveRowKey(final Class<?> targetType) {
        final EntityMapping mapping = MAPPINGS.get(targetType);
        final RowKey key = mapping.rowKey;
        if (key != null) {
            return key;
        }

        final List<String> ids = QueryUtil.idPropNames(targetType);
        if (ids.size() > 1) {
            throw new IllegalArgumentException("Multiple ids: " + ids + " defined/annotated in class: " + ClassUtil.getCanonicalClassName(targetType));
        }

        return mapping.setRowKey(ids.isEmpty() ? null : resolveRowKeyProperty(targetType, ids.get(0)), false);
    }

    // KeyValue copies its qualifier. The family array, in contrast, is retained as a key of Put's
    // live family map, so each Put must encode its own family bytes.
    record WriteColumn(String family, byte[] qualifier, boolean explicitQualifier, boolean fixedFamily) {
        byte[] topLevelQualifier() {
            return fixedFamily || explicitQualifier ? qualifier : N.EMPTY_BYTE_ARRAY;
        }
    }

    static Map<String, WriteColumn> getClassFamilyColumnNameMap(final Class<?> entityClass, final NamingPolicy namingPolicy) throws IllegalArgumentException {
        N.checkArgNotNull(entityClass, cs.entityClass);
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);

        return MAPPINGS.get(entityClass).writeColumns.computeIfAbsent(namingPolicy, policy -> {
            final BeanInfo entityInfo = ParserUtil.getBeanInfo(entityClass);
            final ColumnFamily annotation = entityInfo.getAnnotation(ColumnFamily.class);
            final String defaultFamily = hasColumnFamilyValue(annotation) ? annotation.value() : null;
            final Map<String, WriteColumn> columns = HashMap.newHashMap(entityInfo.propInfoList.size());

            for (final PropInfo property : entityInfo.propInfoList) {
                final String family = getWrittenColumnFamily(property, defaultFamily, policy);
                final boolean explicit = property.columnName.isPresent();
                final boolean fixed = defaultFamily != null || hasColumnFamilyValue(property.getAnnotation(ColumnFamily.class));
                final String qualifier = explicit ? property.columnName.get() : fixed ? formatName(property.name, policy) : family;
                columns.put(property.name, new WriteColumn(family, toFamilyQualifierBytes(qualifier), explicit, fixed));
            }

            return columns;
        });
    }

    private static Map<String, ReadFamily> buildReadFamilies(final BeanInfo entityInfo, final Method rowKeySetMethod) {
        final ColumnFamily defaultColumnFamily = entityInfo.getAnnotation(ColumnFamily.class);
        final String defaultColumnFamilyName = hasColumnFamilyValue(defaultColumnFamily) ? defaultColumnFamily.value() : null;
        final Map<String, Map<String, ReadColumn>> byFamily = new HashMap<>();
        final Map<String, String> nestedNames = HashMap.newHashMap(entityInfo.propInfoList.size());
        final Map<String, Map<String, ReadColumn>> writers = new HashMap<>();
        final List<Tuple2<String, ReadColumn>> familyVariantClaims = new ArrayList<>();

        for (final PropInfo propInfo : entityInfo.propInfoList) {
            final ColumnFamily annotation = propInfo.getAnnotation(ColumnFamily.class);
            final boolean fixedFamily = hasColumnFamilyValue(annotation) || defaultColumnFamilyName != null;
            final boolean explicit = propInfo.columnName.isPresent();
            final List<String> names = qualifierNames(propInfo, fixedFamily, nestedNames);
            if (rowKeySetMethod != null && rowKeySetMethod.equals(propInfo.setMethod)) {
                // This class can itself be a flattened child. Only in that context is its key a cell.
                registerNestedNames(nestedNames, entityInfo, propInfo, fixedFamily, names);
                continue;
            }

            final ReadColumn binding = ReadColumn.of(entityInfo, propInfo);
            registerCellWriters(writers, binding, defaultColumnFamilyName, fixedFamily);

            final List<String> families;
            if (fixedFamily) {
                families = List.of(hasColumnFamilyValue(annotation) ? annotation.value() : defaultColumnFamilyName);
            } else {
                families = new ArrayList<>(NAMING_POLICIES.length);
                for (final NamingPolicy policy : NAMING_POLICIES) {
                    final String variant = formatName(propInfo.name, policy);
                    if (variant.equals(propInfo.name) || !byFamily.containsKey(variant)) {
                        families.add(variant);
                    } else if (!explicit && !propInfo.jsonXmlType.isBean()) {
                        // A scalar owns only its empty qualifier in an already claimed family.
                        familyVariantClaims.add(Tuple.of(variant, binding));
                    }
                }
            }

            for (final String family : families) {
                final Map<String, ReadColumn> fields = byFamily.computeIfAbsent(family, key -> new HashMap<>(names.size()));
                for (final String name : names) {
                    if (name.isEmpty() && propInfo.jsonXmlType.isBean() && !explicit) {
                        // A flattened bean may fill an unclaimed slot, but never displaces a scalar.
                        fields.putIfAbsent(name, binding);
                    } else if (fixedFamily && !explicit && !name.equals(propInfo.name) && (fields.containsKey(name)
                            || (nestedNames.containsKey(name) && isNestedBeanQualifier(entityInfo, defaultColumnFamilyName, family, name)))) {
                        // A naming variant cannot displace another property in the same family.
                        continue;
                    } else if (!explicit && fields.get(name) instanceof final ReadColumn earlier && earlier.property.columnName.isPresent()) {
                        // An explicit name is written under every naming policy, a property's own name only under some of them.
                        // With @Column("name") first and name, the cell "name" of UPPER_CAMEL_CASE belongs to first.
                        continue;
                    } else {
                        fields.put(name, binding);
                    }
                }
            }

            registerNestedNames(nestedNames, entityInfo, propInfo, fixedFamily, names);
        }

        // A scalar can take an empty-qualifier fallback only if the nested bean remains
        // reachable through a different entry and no other bean competes for its cells.
        for (final Tuple2<String, ReadColumn> claim : familyVariantClaims) {
            final Map<String, ReadColumn> fields = byFamily.get(claim._1);
            final ReadColumn existing = fields.get(EMPTY_QUALIFIER);
            if (existing == null || isSoleRoutableNestedBeanFallback(fields, existing)) {
                fields.put(EMPTY_QUALIFIER, claim._2);
            }
        }

        final Map<String, ReadFamily> result = HashMap.newHashMap(byFamily.size());
        for (final var entry : byFamily.entrySet()) {
            final String family = entry.getKey();
            result.put(family, resolveFamily(entityInfo, entry.getValue(), writers.getOrDefault(family, Map.of())));
        }
        MAPPINGS.get(entityInfo.clazz).nestedNames = nestedNames;
        return result;
    }

    private static List<String> qualifierNames(final PropInfo property, final boolean fixedFamily, final Map<String, String> nestedNames) {
        if (property.columnName.isPresent()) {
            return List.of(property.columnName.get());
        }

        final List<String> names = new ArrayList<>(NAMING_POLICIES.length + 1);
        for (final NamingPolicy policy : NAMING_POLICIES) {
            final String name = formatName(property.name, policy);
            if (fixedFamily || name.equals(property.name) || !nestedNames.containsKey(name)) {
                names.add(name);
            }
        }
        if (property.jsonXmlType.isBean() || !fixedFamily) {
            names.add(EMPTY_QUALIFIER);
        }
        return names;
    }

    private static void registerNestedNames(final Map<String, String> nestedNames, final BeanInfo owner, final PropInfo property, final boolean fixedFamily,
            final List<String> names) {
        final boolean explicit = property.columnName.isPresent();
        // Flattened properties share a family, so an alias cannot displace an earlier property.
        for (final String name : names) {
            final String earlier = explicit ? null : nestedNames.get(name);
            if (earlier != null && owner.getPropInfo(earlier).columnName.isPresent()) {
                continue; // The explicit name of another property wins, as in buildReadFamilies.
            }
            if (!fixedFamily || explicit || name.isEmpty() || name.equals(property.name)) {
                nestedNames.put(name, property.name);
            } else {
                nestedNames.putIfAbsent(name, property.name);
            }
        }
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

    // A scalar may take over a fallback only if that bean is reachable elsewhere in
    // the same family and there is no second nested bean competing for the fallback.
    private static boolean isSoleRoutableNestedBeanFallback(final Map<String, ReadColumn> fields, final ReadColumn fallback) {
        if (!fallback.flattened()) {
            return false;
        }

        boolean reachable = false;
        for (final var entry : fields.entrySet()) {
            if (!entry.getKey().isEmpty()) {
                final ReadColumn binding = entry.getValue();
                if (binding == fallback) {
                    reachable = true;
                } else if (binding.flattened()) {
                    return false;
                }
            }
        }
        return reachable;
    }

    // Whether a nested bean of entityInfo that is flattened into columnFamilyName may write qualifier under some naming
    // policy. Reads only the bean metadata (never buildReadFamilies), so a self-referencing bean cannot recurse.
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
                for (final NamingPolicy namingPolicy : NAMING_POLICIES) {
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
                        for (final NamingPolicy namingPolicy : NAMING_POLICIES) {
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

    // The column family AnyPut.create writes propInfo to under namingPolicy.
    private static String getWrittenColumnFamily(final PropInfo propInfo, final String defaultColumnFamilyName, final NamingPolicy namingPolicy) {
        final ColumnFamily propColumnFamilyAnno = propInfo.getAnnotation(ColumnFamily.class);

        return hasColumnFamilyValue(propColumnFamilyAnno) ? propColumnFamilyAnno.value()
                : Strings.isNotEmpty(defaultColumnFamilyName) ? defaultColumnFamilyName : formatName(propInfo.name, namingPolicy);
    }

    // Enumerate physical names once per top-level writer. Aliases within one flattened bean
    // have the same owner. Its own property map resolves the child after routing the cell.
    private static void registerCellWriters(final Map<String, Map<String, ReadColumn>> writers, final ReadColumn binding, final String defaultFamily,
            final boolean fixedFamily) {
        final PropInfo property = binding.property;
        final BeanInfo nested = binding.flattened() ? ParserUtil.getBeanInfo(property.jsonXmlType.javaType()) : null;

        for (final NamingPolicy policy : NAMING_POLICIES) {
            final String family = getWrittenColumnFamily(property, defaultFamily, policy);
            final Map<String, ReadColumn> columns = writers.computeIfAbsent(family, key -> new HashMap<>());
            if (nested == null) {
                final String qualifier = property.columnName.isPresent() ? property.columnName.get()
                        : fixedFamily ? formatName(property.name, policy) : EMPTY_QUALIFIER;
                recordWriter(columns, qualifier, binding);
            } else {
                for (final PropInfo child : nested.propInfoList) {
                    final String qualifier = child.columnName.isPresent() ? child.columnName.get() : formatName(child.name, policy);
                    recordWriter(columns, qualifier, binding);
                }
            }
        }
    }

    private static void recordWriter(final Map<String, ReadColumn> writers, final String qualifier, final ReadColumn writer) {
        // A family variant can be absent from the earlier field index. Keep the first actual
        // writer in reserve so a contested name can never resolve to no owner at all.
        writers.merge(qualifier, writer, (first, next) -> first == next || first.contested ? first : first.asContested());
    }

    // Use the same name resolution without loading another entity's full mapping. This
    // also keeps self-referential bean types from recursively building their own metadata.
    private static Map<String, String> nestedNames(final Class<?> type) {
        final EntityMapping mapping = MAPPINGS.get(type);
        final Map<String, String> cached = mapping.nestedNames;
        if (cached != null) {
            return cached;
        }

        final BeanInfo nestedBeanInfo = ParserUtil.getBeanInfo(type);
        final boolean defaultFamily = hasColumnFamilyValue(nestedBeanInfo.getAnnotation(ColumnFamily.class));
        final Map<String, String> names = HashMap.newHashMap(nestedBeanInfo.propInfoList.size());
        for (final PropInfo property : nestedBeanInfo.propInfoList) {
            final boolean fixedFamily = defaultFamily || hasColumnFamilyValue(property.getAnnotation(ColumnFamily.class));
            registerNestedNames(names, nestedBeanInfo, property, fixedFamily, qualifierNames(property, fixedFamily, names));
        }
        mapping.nestedNames = names;
        return names;
    }

    // Resolve ambiguous aliases in declaration order, independently of the hash order of family keys.
    private static List<ReadColumn> nestedBeans(final BeanInfo entityInfo, final Map<String, ReadColumn> fields) {
        final Map<String, ReadColumn> candidates = new HashMap<>();
        for (final ReadColumn binding : fields.values()) {
            if (binding.flattened()) {
                candidates.putIfAbsent(binding.property.name, binding);
            }
        }

        if (candidates.isEmpty()) {
            return List.of();
        }

        final List<ReadColumn> ordered = new ArrayList<>(candidates.size());
        for (final PropInfo property : entityInfo.propInfoList) {
            final ReadColumn candidate = candidates.get(property.name);
            if (candidate != null) {
                ordered.add(candidate);
            }
        }
        return ordered;
    }

    private static ReadFamily resolveFamily(final BeanInfo entityInfo, final Map<String, ReadColumn> fields, final Map<String, ReadColumn> writers) {
        // Capture the original fallback before replacing any aliases. A scalar stored at the empty
        // qualifier cannot own other cells in its family.
        final ReadColumn empty = fields.get(EMPTY_QUALIFIER);
        final ReadColumn fallback = empty != null && empty.flattened() ? empty : null;
        final List<ReadColumn> nested = empty == null ? List.of() : nestedBeans(entityInfo, fields);

        // A bean's own name can claim a read alias that belongs to another property's child.
        // Resolve conflicts before inserting aliases, which can change the map's iteration order.
        for (final var entry : writers.entrySet()) {
            if (entry.getValue().contested) {
                entry.setValue(contestedOwner(fields, nested, entry.getKey(), fallback, entry.getValue()));
            }
        }
        fields.putAll(writers);

        if (!nested.isEmpty() && (nested.size() > 1 || nested.getFirst() != fallback)) {
            // A family and its qualifiers may use different naming policies. Resolve the remaining
            // aliases once. An explicit or exact name outranks a generated variant.
            for (final ReadColumn candidate : nested) {
                for (final PropInfo child : ParserUtil.getBeanInfo(candidate.property.jsonXmlType.javaType()).propInfoList) {
                    fields.putIfAbsent(child.columnName.isPresent() ? child.columnName.get() : child.name, candidate);
                }
            }
            for (final ReadColumn candidate : nested) {
                for (final String name : nestedNames(candidate.property.jsonXmlType.javaType()).keySet()) {
                    fields.putIfAbsent(name, candidate);
                }
            }
        }
        return new ReadFamily(fields, fallback);
    }

    private static ReadColumn contestedOwner(final Map<String, ReadColumn> fields, final List<ReadColumn> nested, final String qualifier,
            final ReadColumn fallback, final ReadColumn firstWriter) {
        final ReadColumn direct = fields.get(qualifier);
        if (direct != null && (!direct.flattened() || direct.acceptsNested(qualifier))) {
            return direct;
        }

        // The cell itself does not identify the writing policy. Prefer a matching fallback bean, then
        // the first matching flattened bean in declaration order (not HashMap iteration order).
        if (fallback != null && fallback.acceptsNested(qualifier)) {
            return fallback;
        }
        for (final ReadColumn candidate : nested) {
            if (candidate != fallback && candidate.acceptsNested(qualifier)) {
                return candidate;
            }
        }
        return firstWriter;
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
     *         type, or a row-key property without both a getter and setter. Also thrown if the mapped row key
     *         changes its stored bytes or a versioned property cannot represent the stored timestamps without a collision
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
     * // count == 0 closes the scanner without reading any rows, regardless of offset.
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
     *         unsupported row-key type, or a row-key property without both a getter and setter. Also thrown if the mapped row key
     *         changes its stored bytes or a versioned property cannot represent the stored timestamps without a collision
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

            if (count == 0) {
                return new ArrayList<>();
            }

            final RowMapperMeta<T> meta = resolveRowMapperMeta(targetType, N.typeOf(targetType));

            final List<T> resultList = new ArrayList<>();

            // Stop at the first end-of-scan marker, including when the offset exceeds the number of rows.
            Result result;
            while (count > 0 && (result = resultScanner.next()) != null) {
                if (result.isEmpty()) {
                    continue;
                }
                if (offset > 0) {
                    offset--;
                } else {
                    resultList.add(toValue(meta, result));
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

        final RowMapperMeta<T> meta = resolveRowMapperMeta(targetType, N.typeOf(targetType));

        final List<T> resultList = new ArrayList<>(results.size());

        try {
            for (final Result result : results) {
                if (result.isEmpty()) {
                    continue;
                }

                resultList.add(toValue(meta, result));
            }
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }

        return resultList;
    }

    /**
     * Converts a single HBase {@link Result} into an instance of {@code targetType}.
     *
     * <p>For JavaBean targets every cell, including the first, is matched to a property by family and qualifier, and the
     * row key populates the registered or discovered key property. A property without a cell is not assigned and keeps the
     * value a new instance has. {@link AnyPut#create(Object)} writes no cell for a property that is {@code null} or an empty
     * value wrapper (an empty {@code Optional}, {@code Nullable}, {@code OptionalInt} and the like, a {@code Holder} of
     * {@code null}).</p>
     *
     * <p>Raw JavaBean classes retain their declared generic bounds. For example, a property of type
     * {@code T extends List<Long>} receives {@code Long} elements even when a stored number fits in an integer.</p>
     *
     * <p><b>Row key:</b> the key property always receives the key of the row, decoded as its declared type (for a property
     * declared with a type variable of a generic superclass, as the type {@code targetType} binds it to). Structured keys use
     * their declared generic types. After construction and all cell assignments, the key getter used by
     * {@link AnyPut#create(Object)} on the actual entity class must reproduce the original nonempty row bytes. A getter or
     * setter that normalizes the key to different bytes fails the read. Use {@code String} for keys with padding or
     * noncanonical text formats and {@code byte[]} for arbitrary binary keys.</p>
     *
     * <p><b>Skipped cells:</b> a cell whose family, qualifier or field name cannot be resolved is silently ignored, without
     * creating a nested bean. So is a cell of a read-only property, whose value {@link AnyPut#create(Object)} writes but which
     * cannot be assigned: a property without a setter and without a writable field, such as a getter-only computed property, or
     * a field-backed getter-only property under {@code @AccessFieldByMethod} (on the field or the class). Only that write path
     * decides: a {@code @JsonXmlField(direction = SERIALIZE_ONLY)} property that has a setter is still assigned (as in
     * DynamoDB item mapping), and a read-only property is still skipped when its field declares {@code DESERIALIZE_ONLY}. A
     * read-only nested bean mapped as a single {@code @Column} cell is skipped like any other read-only property.</p>
     *
     * <p><b>Flattened nested beans:</b> a nested bean without {@code @Column} is read from the cells of its column family,
     * whose qualifiers name its properties. (An empty qualifier maps a scalar property stored directly in its family. It does
     * not select a property inside a nested bean.) It is read in one of these ways:</p>
     * <ul>
     *   <li>A mutable nested bean that the property of a mutable entity already holds is filled in place. The instance is the
     *       one the property returns at the row's first cell of that bean: its field's, or its getter's when it has no field or
     *       is under {@code @AccessFieldByMethod}. If the property returns another instance after the last cell, as a getter
     *       that copies or builds a new view on each call does, the filled one is assigned to it through its setter.</li>
     *   <li>A read-only property is filled only if it is backed by a field that holds a mutable instance. The instance is read
     *       from the field, whatever the getter returns, and needs no setter. When the field holds {@code null} or the nested
     *       bean is immutable, the whole family is skipped and the rest of the row is still read. Where the field cannot be
     *       made accessible (a class of a module that does not open its package), the getter is read instead, and the cells are
     *       lost if that returns a copy.</li>
     *   <li>Any other nested bean is created for the row and assigned to its property once, after the last cell of the row, so
     *       a setter or builder method that copies its argument receives it complete. It may be immutable (a record, or a bean
     *       built through its constructor or builder): a nested property without a cell then gets its default value or, only
     *       when the owning entity is mutable, the value it has in the instance the property already holds.</li>
     * </ul>
     * <p>A generic nested bean is read with the type arguments its property declares: the {@code R right} of a
     * {@code Pair<String, Integer>} property is read as an {@code Integer}. Array arguments such as {@code List<Long>[]}
     * retain their component types. If a wildcard or type variable remains unresolved after applying the declared bounds,
     * the mapper uses the nested class's own property declarations.</p>
     *
     * <p><b>Several cells for one property:</b> for a scalar or {@link HBaseColumn}, the first cell of each physical column is
     * its newest in HBase order. If several naming policies left cells for the same property, the greatest timestamp wins, with
     * ties going to the later alias in encounter order.</p>
     *
     * <p>Versioned collections and maps combine the versions from all matching columns, newest first in lists and
     * insertion-ordered containers. The last value encountered for a timestamp wins, including aliases, duplicate coordinates
     * in a client-built result and versions inside older serialized containers. A generic property that can hold
     * either format must decode every cell, including superseded aliases: an unreadable cell fails the conversion, because its
     * physical timestamp cannot identify all the versions its contents might supply. When the property has a single cell, a
     * list serialized in it keeps each timestamp in its first position with its last value, and a serialized map keeps the last
     * value for each embedded timestamp even when the original map keys differ. A value type that accepts any text
     * ({@code String}, {@code Object}) reads such a serialized cell as one version at the cell's timestamp containing that whole
     * text; its embedded versions are not recovered.</p>
     *
     * <p>A map holds each version under its timestamp converted to the key type it declares ({@code String} keys hold its
     * decimal text, {@code Date} keys that instant, and so on). A custom comparator must distinguish different timestamps,
     * including timestamps inside a serialized collection. See "Versioned properties" in the class documentation for supported
     * types and conversions. Standard {@link CopyOnWriteArrayList} and {@link CopyOnWriteArraySet} containers are filled in
     * bulk. An {@link ArrayBlockingQueue} is created with a capacity equal to the number of decoded versions, with a minimum of
     * one for an empty legacy cell.</p>
     *
     * <p><b>Several properties for one cell:</b> when only one property writes a cell across all naming policies, the reader
     * routes it to that property. For example, a nested {@code id} can share the row key's name because the row key is never
     * written as a cell. If several properties can write the same cell, only one can read it back: an explicit {@code @Column}
     * name takes precedence over a property of that Java name, whatever their order. A direct qualifier mapping
     * takes precedence, followed by a matching nested bean in the family. If neither identifies a property, the first declared
     * writer receives the cell. For a qualifier with no known writer or direct mapping, the first declared nested bean with an
     * exact property or {@code @Column} name takes precedence over a naming variant.</p>
     *
     * <p><b>Single-value targets:</b> a non-empty {@link Result} must contain exactly one cell.</p>
     * <ul>
     *   <li>{@code byte[]} and {@link ByteBuffer} receive a copy of its raw bytes.</li>
     *   <li>A target declared as {@link Number} (including wrapped and versioned values) infers an integral or decimal type
     *       from the stored text and retains significant digits that would be lost in a {@code double}.</li>
     *   <li>An {@link HBaseColumn} target is read from its cell's {@code "version:value"} text, the form
     *       {@code AnyPut.addColumn(family, qualifier, value)} writes for an {@code HBaseColumn} value. Unlike an
     *       {@code HBaseColumn} property of an entity, it never takes the cell's timestamp as its version: a bare value whose
     *       text happens to match {@code "<version>:<value>"} (such as {@code 7:abc}) is read as version 7 whatever the cell
     *       timestamp is, a zero-length cell reads as {@code null}, and other bare text (one an entity property wrote, such as
     *       {@code abc}) fails with {@link IllegalArgumentException}.</li>
     *   <li>Other text values use {@link Type#valueOf(String)}. A class it cannot create from text, such as {@code Year}, fails
     *       with {@link IllegalArgumentException}. {@link Map} targets are rejected.</li>
     * </ul>
     *
     * <p>Conversion reads the cells through {@code result.cellScanner()}, which resets and then
     * advances the {@link Result}'s single internal cell cursor; the same {@code Result} instance
     * can be converted repeatedly, but not concurrently from several threads.</p>
     *
     * <p>Entity-class requirements:</p>
     * <ul>
     *   <li>JavaBean conventions (getters/setters). Records, constructor-backed beans and builder-backed
     *       beans receive properties through their constructors or builders. A row key still requires both
     *       a getter and a setter on the entity and a writable slot during construction.</li>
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
     *         row-key property without both a getter and setter, if the decoded key would change when written,
     *         or if a versioned collection or map cannot represent each timestamp distinctly
     * @throws UncheckedIOException if reading cells from {@code result} fails with an {@link IOException}
     * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
     * @see Result
     */
    public static <T> T toEntity(final Result result, final Class<T> targetType) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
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

        checkResultType(type);
        // Result implements CellScanner with a single cursor. Always reset it with
        // cellScanner() when reading, including on a second conversion of the same Result.
        if (result.isEmpty()) {
            return type.defaultValue();
        }

        try {
            return type.isBean() ? readBean(resolveRowMapperMeta(targetType, type), result) : readScalar(CellDecoder.of(type), result);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void checkResultType(final Type<?> type) {
        if (type.isMap() || Map.class.isAssignableFrom(type.javaType())) {
            throw new IllegalArgumentException("Map type is not supported for HBase result conversion");
        }
    }

    private static <T> T toValue(final RowMapperMeta<T> meta, final Result result) throws IOException {
        // Batch reads skip missing rows, so an unsupported type is rejected on the first row to be
        // converted. A single-row request validates before its empty check.
        checkResultType(meta.type);
        if (result.isEmpty()) {
            return meta.type.defaultValue();
        }

        return meta.entityInfo == null ? readScalar(meta.scalarDecoder, result) : readBean(meta, result);
    }

    private static <T> T readScalar(final CellDecoder<T> decoder, final Result result) throws IOException {
        final CellScanner cellScanner = result.cellScanner();
        if (!cellScanner.advance()) {
            return decoder.type.defaultValue();
        }

        final T value = decoder.decode(cellScanner.current());
        if (cellScanner.advance()) {
            final Cell extraCell = cellScanner.current();
            throw new IllegalArgumentException(
                    "Cannot convert a result with more than one cell to class: " + ClassUtil.getCanonicalClassName(decoder.type.javaType())
                            + ". Found unexpected extra column: " + getFamilyString(extraCell) + ":" + getQualifierString(extraCell));
        }

        return value;
    }

    private static <T> T readBean(final RowMapperMeta<T> meta, final Result result) throws IOException {
        final Object entity = meta.entityInfo.createBeanResult();
        final BeanCells root = new BeanCells(entity, false);
        Map<NestedBean, BeanCells> children = null;

        final CellScanner scanner = result.cellScanner();
        // A native Result scans its own backing array in order. Retain the scanner for
        // its reset and error semantics. Custom scanners may expose different cells.
        final Cell[] row = scanner == result && result.getClass() == Result.class ? result.rawCells() : null;
        int index = -1;
        Cell keyCell = null;
        String keyText = null;
        Cell previous = null;
        ReadFamily family = null;
        VersionedColumn versions = null;

        while (scanner.advance()) {
            index++;
            final Cell cell = scanner.current();
            if (previous == null && meta.rowKeyDecoder != null) {
                keyCell = cell;
                final Object key;
                if (meta.rowKeyDecoder.binary) {
                    // Keys never use the legacy binary cell escape. Retain the physical bytes for
                    // comparison even if the setter mutates its private copy of the decoded key.
                    key = toBinaryValue(meta.rowKeyDecoder.type, CellUtil.cloneRow(cell), false);
                } else {
                    keyText = getRowKeyString(cell);
                    key = meta.rowKeyDecoder.decodeText(keyText, true);
                }

                if (meta.entityInfo.isImmutable) {
                    // Before construction, entity holds the argument array or builder.
                    meta.rowKeyProperty.setPropValue(entity, key);
                } else {
                    Beans.setPropValue(entity, meta.rowKeyProperty.setMethod, key);
                }
            }

            // HBase groups a column's versions newest first. Reuse the entire binding,
            // including the decision to skip scalars and unmapped cells, for the rest.
            if (previous == null || !CellUtil.matchingFamily(previous, cell)) {
                family = meta.families.get(getFamilyString(cell));
            } else if (family == null || CellUtil.matchingQualifier(previous, cell)) {
                if (versions != null) {
                    versions.add(cell, index);
                }
                continue;
            }

            previous = cell;
            versions = null;
            if (family == null) {
                continue;
            }

            final String qualifier = getQualifierString(cell);
            final ReadColumn binding = family.resolve(qualifier);
            if (binding == null) {
                continue;
            }

            final NestedBean nested = binding.nested;
            if (nested == null) {
                if (binding.column.writable) {
                    versions = root.add(binding.column, cell, row, index);
                }
                continue;
            }

            // The empty qualifier belongs to a scalar. A field-backed read-only bean
            // can still receive its own cells if it already holds a mutable instance.
            if (qualifier.isEmpty() || nested.property.field == null && nested.property.isSkippedOnWrite()) {
                continue;
            }

            final PropertyColumn column = nested.resolve(qualifier);
            if (column == null || !column.writable) {
                continue;
            }

            BeanCells child = children == null ? null : children.get(nested);
            if (child == null) {
                child = nestedBeanCells(meta.entityInfo, entity, nested);
                if (child == null) {
                    continue;
                }
                if (children == null) {
                    children = new LinkedHashMap<>(4);
                }
                children.put(nested, child);
            }
            versions = child.add(column, cell, row, index);
        }

        root.assign();
        if (children != null) {
            // Assign complete beans because setters and builders can copy their arguments.
            for (final var entry : children.entrySet()) {
                final PropInfo property = entry.getKey().property;
                final BeanCells child = entry.getValue();
                child.assign();
                if (!child.held) {
                    property.setPropValue(entity, entry.getKey().beanInfo.finishBeanResult(child.target));
                } else if (!property.isSkippedOnWrite() && property.getPropValue(entity) != child.target) {
                    // A getter may return a fresh copy each time.
                    property.setPropValue(entity, child.target);
                }
            }
        }
        final T bean = meta.entityInfo.finishBeanResult(entity);
        // The setter argument alone is not the key a later put or delete will see. Even a
        // different property's setter can change it. Keep the mapper's registration snapshot
        // unless a builder actually produced a subclass with its own key. Synthetic results
        // with an empty key retain their historical default-value conversion.
        if (keyCell != null && keyCell.getRowLength() != 0) {
            final Method getter = bean == null ? null
                    : bean.getClass() == meta.type.javaType() ? meta.rowKeyProperty.getMethod : getRowKeyGetMethod(bean.getClass());
            if (getter == null || !matchesRowKey(keyCell, keyText, Beans.getPropValue(bean, getter))) {
                throw new IllegalArgumentException(
                        "The " + meta.rowKeyDecoder.type.name() + " property cannot preserve this row key. Use a String for text or byte[] for binary keys");
            }
        }
        return bean;
    }

    private static BeanCells nestedBeanCells(final BeanInfo parent, final Object entity, final NestedBean nested) {
        final PropInfo property = nested.property;
        final BeanInfo info = nested.beanInfo;
        if (!parent.isImmutable && !info.isImmutable) {
            final Object held = getHeldNestedBean(property, entity);
            if (held != null) {
                return new BeanCells(held, true);
            }
        }
        if (property.isSkippedOnWrite()) {
            return null;
        }

        final Object target = info.createBeanResult();
        if (!parent.isImmutable && info.isImmutable) {
            // Preserve constructor defaults for nested properties that lack cells. An immutable
            // parent's intermediate builder cannot be queried for an existing child.
            final Object existing = property.getPropValue(entity);
            if (existing != null) {
                for (final PropInfo field : info.propInfoList) {
                    // A computed getter has no constructor or builder slot. Evaluating it
                    // may depend on another property that the incoming row will replace.
                    if (!field.isSkippedOnWrite()) {
                        field.setPropValue(target, field.getPropValue(existing));
                    }
                }
            }
        }
        return new BeanCells(target, false);
    }

    // Group by the destination within one bean. A naming-policy migration can leave several
    // physical columns for one property, and two properties may hold beans of the same class.
    private static final class BeanCells {
        final Object target;
        final boolean held;
        // A Cell, or a VersionedColumn if the property keeps every version, in the order the properties are first seen.
        private final Map<PropertyColumn, Object> columns = new LinkedHashMap<>();

        BeanCells(final Object target, final boolean held) {
            this.target = target;
            this.held = held;
        }

        VersionedColumn add(final PropertyColumn column, final Cell cell, final Cell[] row, final int index) {
            if (!column.multiVersion) {
                // Decode the winning cell once, after all aliases have been seen.
                final Cell first = (Cell) columns.putIfAbsent(column, cell);
                // A client-built Result may interleave versions of the same column. Keep
                // its first cell, comparing timestamps only across different columns.
                if (first != null && cell.getTimestamp() >= first.getTimestamp() && !CellUtil.matchingColumn(first, cell)) {
                    columns.put(column, cell);
                }
                return null;
            }

            final VersionedColumn existing = (VersionedColumn) columns.get(column);
            if (existing != null) {
                existing.merge(cell, index);
                return existing;
            }

            final VersionedColumn versions = new VersionedColumn(cell, row, index, column);
            columns.put(column, versions);
            return versions;
        }

        void assign() {
            for (final var entry : columns.entrySet()) {
                if (entry.getValue() instanceof final VersionedColumn versions) {
                    versions.assign(target);
                } else {
                    final PropertyColumn column = entry.getKey();
                    column.property.setPropValue(target, column.decode((Cell) entry.getValue()));
                }
            }
        }
    }

    // Resolve metadata on first use so an empty stream never initializes an unused mapper.
    // Publishing a single immutable snapshot prevents readers from mixing registrations.
    private static <T> Function<Result, T> createRowMapper(final Class<T> targetType) {
        return new Function<>() {
            private volatile RowMapperMeta<T> meta;

            @Override
            public T apply(final Result result) {
                N.checkArgNotNull(result, cs.result);
                RowMapperMeta<T> current = meta;
                if (current == null) {
                    current = resolveRowMapperMeta(targetType, N.typeOf(targetType));
                    meta = current;
                }

                try {
                    return toValue(current, result);
                } catch (final IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        };
    }

    // entityInfo is null for a single-value type, which only uses scalarDecoder.
    private record RowMapperMeta<T>(Type<T> type, BeanInfo entityInfo, CellDecoder<T> scalarDecoder, PropInfo rowKeyProperty, CellDecoder<?> rowKeyDecoder,
            Map<String, ReadFamily> families) {
    }

    private static <T> RowMapperMeta<T> resolveRowMapperMeta(final Class<T> targetType, final Type<T> type) {
        if (!type.isBean() || Map.class.isAssignableFrom(targetType)) {
            return new RowMapperMeta<>(type, null, CellDecoder.of(type), null, null, null);
        }

        // Root properties need the same bounds as flattened beans. Otherwise [12] in T extends List<Long> becomes List<Integer>.
        return resolveRowKey(targetType).reader(type, ContainerTypes.beanInfo(type));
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

    // The setter erases a generic superclass's K to Object and a List<Number> to List.
    // Use the resolved property type in both cases so a put or delete can reproduce the key.
    private static Type<?> getRowKeyType(final PropInfo rowKeyProperty) {
        final Class<?> parameterType = rowKeyProperty.setMethod.getParameterTypes()[0];
        final Type<?> type = parameterType.isAssignableFrom(rowKeyProperty.clazz) ? rowKeyProperty.type : N.typeOf(parameterType);

        return withoutOwnCodec(type, rowKeyProperty.setMethod.getGenericParameterTypes()[0]);
    }

    // A put writes a key in the default text of its class, whatever codec the property declares, so that AnyGet.of(255L) finds
    // the row. Read it in the same way: a hexadecimal codec would take the key "255" for 597. Only a class without a default
    // text codec keeps the declared one, which may be able to read its toString() text.
    // declared: the type as the setter declares it. A codec of a whole List<Long> does not tell the element type.
    private static Type<?> withoutOwnCodec(final Type<?> type, final java.lang.reflect.Type declared) {
        if (type instanceof JSONType || type instanceof XMLType) {
            final Type<?> content = type.parameterTypes().getFirst();
            // JSON<Object> reads the key of a map as a Map, Object would return its text.
            return type instanceof JSONType && content.equals(DEFAULT_TEXT) ? type : withoutOwnCodec(content, declared);
        }

        final ParameterizedType generic = declared instanceof final ParameterizedType parameterized
                && (parameterized.getRawType() == type.javaType() || isCollectionSuperType((Class<?>) parameterized.getRawType(), type.javaType()))
                        ? parameterized
                        : null;

        if (isOwnCodec(type) || type.javaType() == Number.class) {
            final Type<?> standard = generic == null ? N.typeOf(type.javaType()) : Type.of(generic);
            return standard.isObject() ? type : standard;
        } else if (type.isBean()) {
            return type;
        }

        final java.lang.reflect.Type[] declaredArguments = generic != null ? generic.getActualTypeArguments()
                : declared instanceof final GenericArrayType array ? new java.lang.reflect.Type[] { array.getGenericComponentType() } : null;
        final List<Type<?>> arguments = new ArrayList<>(argumentsOf(type));
        for (int i = 0; i < arguments.size(); i++) {
            final boolean paired = declaredArguments != null && declaredArguments.length == arguments.size();
            arguments.set(i, withoutOwnCodec(arguments.get(i), paired ? declaredArguments[i] : null));
        }
        return withArguments(type, arguments);
    }

    // A codec of a List may be declared for a property of type Collection.
    private static boolean isCollectionSuperType(final Class<?> declared, final Class<?> cls) {
        return Collection.class.isAssignableFrom(declared) && declared.isAssignableFrom(cls);
    }

    /**
     * How the cells of a type are written: in the text of {@code type}, or, if {@code codecTexts} is not {@code null}, in the
     * default text of what it returns for the (unwrapped) value.
     */
    private record CellCodec(Type<?> type, Function<Object, Object> codecTexts) {
    }

    /**
     * Returns the codec that writes the cells of {@code type}: {@link #DEFAULT_TEXT} for the default text of the value,
     * which every type has unless it is or contains its own codec (see {@code isOwnCodec}).
     */
    private static CellCodec cellCodecOf(final Type<?> type) {
        if (!hasOwnCodec(type)) {
            return new CellCodec(DEFAULT_TEXT, null);
        }

        final Type<?> codec = withoutJson(type);
        final boolean needsContainerText = needsContainerText(codec);
        if (needsContainerText || storesNullAsFalse(type, true)) {
            Type<?> held = codec;
            while (isObjectWrapperClass(held.javaType())) {
                held = held.parameterTypes().getFirst();
            }
            // Keep the historical JSON booleans for a null-sensitive pair or wrapper, but encode its
            // other parts individually. Writing a sibling HexLong in decimal changes 16 to 22 on read.
            return new CellCodec(codec, codecTextsOf(held, !needsContainerText));
        }
        return new CellCodec(codec, null);
    }

    /**
     * Tells whether {@code type} is or contains a map, multimap, multiset, entry or {@code Iterable}
     * with a codec for its keys, values or elements.
     * The library writes these by the classes of their contents, without the codecs, but reads them with the codecs: the value
     * 16 of a {@code Map<String, HexLong>} would be stored as {@code 16} and read as 22.
     */
    private static boolean needsContainerText(final Type<?> type) {
        if (!hasOwnCodec(type) || isOwnCodec(type)) {
            return false;
        }

        final Class<?> cls = type.javaType();
        if (cls == Iterable.class || Map.class.isAssignableFrom(cls) || Multimap.class.isAssignableFrom(cls) || Multiset.class.isAssignableFrom(cls)
                || isEntryClass(cls)) {
            return true;
        }

        for (final Type<?> argument : argumentsOf(type)) {
            if (needsContainerText(argument)) {
                return true;
            }
        }
        return false;
    }

    // A Pair may be used as an entry, but its text is an array.
    private static boolean isEntryClass(final Class<?> cls) {
        return Map.Entry.class.isAssignableFrom(cls) && !Pair.class.isAssignableFrom(cls);
    }

    /**
     * Returns a function that replaces every part of a value of {@code type} that has its own codec by the text of that codec, so
     * that the default text of the result is what the read of {@code type} expects. Containers on the way to such a part become
     * plain maps and lists. Parts without a codec, nulls and values of another class than declared are returned as they are.
     * With {@code keepBooleans}, null-sensitive Boolean codecs keep their default JSON form as well.
     */
    private static Function<Object, Object> codecTextsOf(final Type<?> type, final boolean keepBooleans) {
        final Class<?> cls = type.javaType();
        if (isOwnCodec(type)) {
            if (keepBooleans && cls == Boolean.class && type.stringOf(null) != null) {
                return value -> value;
            }
            return value -> isInstance(cls, value) ? stringOf(type, value) : value;
        } else if (!hasOwnCodec(type)) {
            return value -> value;
        }

        final List<Function<Object, Object>> parts = new ArrayList<>();
        for (final Type<?> argument : argumentsOf(type)) {
            parts.add(codecTextsOf(argument, keepBooleans));
        }
        final Function<Object, Object> first = parts.getFirst();
        final Function<Object, Object> second = parts.size() > 1 ? parts.get(1) : null;

        if (isObjectWrapperClass(cls)) {
            return value -> ValueWrappers.isObjectWrapper(value) ? first.apply(ValueWrappers.contentOf(value)) : value;
        } else if (Map.class.isAssignableFrom(cls)) {
            return value -> value instanceof final Map<?, ?> map ? codecTextsOfEntries(map.entrySet(), first, second) : value;
        } else if (Multimap.class.isAssignableFrom(cls)) {
            return value -> value instanceof final Multimap<?, ?, ?> multimap
                    ? codecTextsOfEntries(multimap, first, elements -> codecTextsOfElements((Collection<?>) elements, second))
                    : value;
        } else if (Multiset.class.isAssignableFrom(cls)) {
            // Its text maps each element to its number of occurrences.
            return value -> value instanceof final Multiset<?> multiset ? codecTextsOfEntries(multiset.toMap().entrySet(), first, count -> count) : value;
        } else if (isEntryClass(cls)) {
            return value -> value instanceof final Map.Entry<?, ?> entry ? codecTextsOfEntries(List.of(entry), first, second) : value;
        } else if (cls == Iterable.class || Collection.class.isAssignableFrom(cls)) {
            return value -> value instanceof final Iterable<?> elements ? codecTextsOfElements(elements, first) : value;
        } else if (type.isObjectArray()) {
            return value -> value instanceof final Object[] elements ? codecTextsOfElements(Arrays.asList(elements), first) : value;
        } else if (Pair.class.isAssignableFrom(cls)) {
            return value -> value instanceof final Pair<?, ?> pair ? codecTextsOfParts(parts, pair.left(), pair.right()) : value;
        } else if (Triple.class.isAssignableFrom(cls)) {
            return value -> value instanceof final Triple<?, ?, ?> triple ? codecTextsOfParts(parts, triple.left(), triple.middle(), triple.right()) : value;
        } else if (Tuple.class.isAssignableFrom(cls)) {
            return value -> value instanceof final Tuple<?> tuple ? codecTextsOfParts(parts, tuple.toArray()) : value;
        }
        return value -> isInstance(cls, value) ? stringOf(type, value) : value;
    }

    private static Map<Object, Object> codecTextsOfEntries(final Iterable<? extends Map.Entry<?, ?>> entries, final Function<Object, Object> keyTexts,
            final Function<Object, Object> valueTexts) {
        final Map<Object, Object> texts = new LinkedHashMap<>();
        for (final Map.Entry<?, ?> entry : entries) {
            final Object key = keyTexts.apply(entry.getKey());
            // Distinct keys (for example two byte[] instances) can have identical codec text.
            // A null first value must not hide the collision.
            if (texts.containsKey(key)) {
                throw new IllegalArgumentException("Duplicate HBase map key after codec conversion");
            }
            texts.put(key, valueTexts.apply(entry.getValue()));
        }
        return texts;
    }

    private static List<Object> codecTextsOfElements(final Iterable<?> elements, final Function<Object, Object> elementTexts) {
        final List<Object> texts = elements instanceof final Collection<?> collection ? new ArrayList<>(collection.size()) : new ArrayList<>();
        for (final Object element : elements) {
            texts.add(elementTexts.apply(element));
        }
        return texts;
    }

    private static List<Object> codecTextsOfParts(final List<Function<Object, Object>> partTexts, final Object... parts) {
        final List<Object> texts = new ArrayList<>(parts.length);
        for (int i = 0; i < parts.length; i++) {
            texts.add(partTexts.get(i).apply(parts[i]));
        }
        return texts;
    }

    // ClassUtil.wrap would also turn float[] into Float[].
    private static boolean isInstance(final Class<?> cls, final Object value) {
        return (cls.isPrimitive() ? ClassUtil.wrap(cls) : cls).isInstance(value);
    }

    @SuppressWarnings("unchecked")
    private static String stringOf(final Type<?> type, final Object value) {
        return ((Type<Object>) type).stringOf(value);
    }

    /**
     * Tells whether {@code type} would write a null in it as {@code false}. {@code BooleanInt} and {@code BooleanChar} write a null as
     * {@code 0} or {@code N}. A collection, an array and the wrapper of a whole cell handle a null themselves, but a {@code Pair}, a
     * {@code Tuple} or an {@code Optional} in a list asks the codec. Both codecs also read {@code true}, {@code false} and
     * {@code null}, so those Boolean parts can keep the default text independently of their siblings.
     */
    private static boolean storesNullAsFalse(final Type<?> type, final boolean isWholeCell) {
        if (isOwnCodec(type) || type.isBean() || type instanceof XMLType) {
            return false;
        }

        final boolean wrapsCell = isWholeCell && isObjectWrapperClass(type.javaType());
        for (final Type<?> argument : argumentsOf(type)) {
            if (!wrapsCell && !type.isCollection() && !type.isObjectArray() && argument.javaType() == Boolean.class && isOwnCodec(argument)
                    && argument.stringOf(null) != null || storesNullAsFalse(argument, wrapsCell)) {
                return true;
            }
        }
        return false;
    }

    // JSON<X> is written as X: the default text of a container, map or bean is JSON already, and JSON<X> reads a scalar X from
    // the text of X itself. Its own text of an enum has quotes, which it cannot read.
    // A Number or XML<...> without an own codec (see isOwnCodec) keeps the default text next to an argument that has one.
    private static Type<?> withoutJson(final Type<?> type) {
        if (type instanceof JSONType) {
            return withoutJson(type.parameterTypes().getFirst());
        } else if (isOwnCodec(type) || type.isBean()) {
            return type;
        } else if (type instanceof XMLType || type.javaType() == Number.class) {
            return N.typeOf(type.javaType());
        }

        final List<Type<?>> arguments = new ArrayList<>(argumentsOf(type));
        arguments.replaceAll(HBaseExecutor::withoutJson);
        return withArguments(type, arguments);
    }

    private static boolean hasOwnCodec(final Type<?> type) {
        if (isOwnCodec(type)) {
            return true;
        } else if (type.isBean() || type instanceof XMLType) {
            return false;
        }

        for (final Type<?> argument : argumentsOf(type)) {
            if (hasOwnCodec(argument)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Tells whether {@code type} itself, whatever its arguments, is a codec chosen by name or class ({@code @Type},
     * {@code @JsonXmlField}) that is not the default one of its Java class and that the read applies to the text it wrote:
     * <ul>
     * <li>{@code JSON<...>} is none (see {@code withoutJson}), nor is the {@code EnumType} of an enum: enums are stored by name,
     *     which each of them reads.</li>
     * <li>A codec of {@code Number} is none: the read infers a {@code Number} from the text without it.</li>
     * <li>{@code XML<...>} around another codec is none: it writes its content without that codec but reads it with it, which
     *     could take the text 255 for 0x255. Nor is {@code XML<Object>}, which reads a list as an empty map.</li>
     * </ul>
     */
    private static boolean isOwnCodec(final Type<?> type) {
        if (type instanceof JSONType || type instanceof ObjectType || type instanceof EnumType || type.isBean() || type.isObjectArray()
                || type.name().startsWith("? ") || type.javaType() == Number.class
                || (type instanceof XMLType && (type.javaType() == Object.class || hasOwnCodec(type.parameterTypes().getFirst())))) {
            // An open type variable (an ObjectType) or a wildcard has no codec either, although its name differs from that of its class.
            return false;
        }

        final Type<?> standard = N.typeOf(type.javaType());
        return type.parameterTypes().isEmpty() ? !type.equals(standard) : type.getClass() != standard.getClass();
    }

    private static List<Type<?>> argumentsOf(final Type<?> type) {
        return type.isObjectArray() ? List.of(type.elementType()) : type.parameterTypes();
    }

    // Returns type with other type arguments or another array component, or type itself if they are its own.
    private static Type<?> withArguments(final Type<?> type, final List<Type<?>> arguments) {
        if (arguments.equals(argumentsOf(type))) {
            return type;
        } else if (type.isObjectArray()) {
            return N.typeOf(arguments.getFirst().name() + "[]");
        }

        final StringJoiner name = new StringJoiner(", ", type.name().substring(0, type.name().indexOf('<') + 1), ">");
        for (final Type<?> argument : arguments) {
            name.add(argument.name());
        }
        return N.typeOf(name.toString());
    }

    private static boolean matchesRowKey(final Cell cell, final String text, final Object value) {
        final Object held = ValueWrappers.unwrap(value);
        // UTF-8 decoding can replace malformed bytes with U+FFFD. A literal U+FFFD is valid,
        // so check the physical bytes in that case. Ordinary string and numeric keys need no byte copy.
        if (text != null && text.indexOf('\ufffd') < 0) {
            if (held instanceof final String key) {
                return text.equals(key);
            }
            if (held instanceof Number) {
                return text.equals(N.stringOf(held));
            }
        }
        final byte[] bytes = toRowKeyBytes(held);
        return bytes != null && CellUtil.matchingRows(cell, bytes);
    }

    private static Class<?> valueClass(final Type<?> type) {
        Type<?> leaf = type;
        while (isObjectWrapperClass(leaf.javaType()) && !leaf.parameterTypes().isEmpty()) {
            leaf = leaf.parameterTypes().getFirst();
        }
        return leaf.javaType();
    }

    private static boolean isWrappedByteArrayType(final Type<?> type) {
        return type != null && isObjectWrapperClass(type.javaType()) && valueClass(type) == byte[].class;
    }

    // Builds the value of the binary `type` from a cell's (or row's) bytes, wrapping it in each wrapper level.
    // With decodeLegacyText (cell values, not row keys: see readBean), a wrapper of byte[] (not of ByteBuffer) also reads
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

        final Object leafValue;

        if (valueClass(type) == ByteBuffer.class) {
            leafValue = ByteBuffer.wrap(bytes);
        } else if (bytes.length == 0) {
            leafValue = null;
        } else {
            final byte[] legacy = decodeLegacyText ? parseLegacyByteArrayText(bytes) : null;
            leafValue = legacy == null ? bytes : legacy;
        }

        return wrapValue(type, leafValue);
    }

    // Wraps leafValue in each wrapper level of `type`; a null leaf makes the innermost wrapper empty (as Type.valueOf("") does).
    private static Object wrapValue(final Type<?> type, final Object leafValue) {
        final Class<?> cls = type.javaType();

        if (!isObjectWrapperClass(cls)) {
            return leafValue;
        }

        return ValueWrappers.wrapElement(cls, wrapValue(type.parameterTypes().getFirst(), leafValue));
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
    // WHY a hand-written scanner, not a regex: java.util.regex recurses once per repetition of a capturing group, so a legacy
    // cell of a few thousand elements would overflow the stack. This scan is linear, does not recurse, and checks the
    // canonical form directly, so the decoded array always renders back to exactly these bytes.
    static byte[] parseLegacyByteArrayText(final byte[] bytes) {
        // WHY two scans: every write of a wrapped byte[] asks this (see escapeLegacyByteArrayText), also for a large binary value
        // that merely starts with '[' and ends with ']'. The first scan validates and counts without allocating. Only canonical
        // text, which is rare and small, is scanned again into an array of its exact size.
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

    // Earlier writers used erased metadata for generic roots and nested beans. If the resolved type is versioned but
    // the erased type is not, returns the whole property type for the legacy decoder, otherwise null. For example, a property
    // declared as T extends List<HBaseColumn<Long>> appeared to be a List<Object>, and the writer stored all its versions as
    // one text cell at the put's timestamp, which is no value of a single Long version.
    private static Type<?> legacyVersionedType(final BeanInfo propBeanInfo, final PropInfo columnPropInfo) {
        final BeanInfo classBeanInfo = ParserUtil.getBeanInfo(propBeanInfo.clazz);

        if (propBeanInfo == classBeanInfo && columnPropInfo.declaringClass == propBeanInfo.clazz) {
            return null;
        }

        final PropInfo classPropInfo = classBeanInfo.getPropInfo(columnPropInfo.name);

        return classPropInfo == null || versionedValueType(classPropInfo.jsonXmlType) != null ? null : columnPropInfo.jsonXmlType;
    }

    // The type whose legacy text the reader looks for in a cell of this versioned property before it decodes the cell as
    // one binary version (see decodeVersionedCell): legacyVersionedType when valueType, the property's HBaseColumn value type,
    // wraps byte[]; otherwise null. The write side (AnyPut.create) escapes by the same type (see toVersionedValueBytes).
    static Type<?> legacyVersionedTextType(final BeanInfo propBeanInfo, final PropInfo columnPropInfo, final Type<?> valueType) {
        return isWrappedByteArrayType(valueType) ? legacyVersionedType(propBeanInfo, columnPropInfo) : null;
    }

    // Keep the reader and AnyPut in sync for T, List<T> and Map<K, T> where T is HBaseColumn<V>.
    // For a non-versioned property the caller handles the property type itself.
    static Type<?> versionedValueType(final Type<?> type) {
        if (type.javaType() == HBaseColumn.class) {
            return type.elementType();
        }

        // Only a declared version slot was expanded in older rows. Keep the JSON cell layout of
        // fixed subclasses and check the actual slot too. Groups<T> can hold lists of T, for example.
        if (!(type.isMap() || type.isCollection()) || TypeFactory.hasInheritedContainerParameters(type) || type.parameterTypes().isEmpty()
                || type.parameterTypes().getLast().javaType() != HBaseColumn.class) {
            return null;
        }

        final Type<?> column = ContainerTypes.element(type);
        return column.javaType() == HBaseColumn.class ? column.elementType() : null;
    }

    // Decodes a cell of a versioned property: an HBaseColumn of the cell's value at the cell's timestamp. A cell whose text is no
    // value of the decoder's type is, when legacyType is given (see legacyVersionedType), decoded as the text cell an earlier version wrote:
    // the HBaseColumn, or the Collection of them, that its text holds, each at its own version. A text that is no such value
    // either fails with the original exception. A value type that accepts any text (String, Object) reads such a cell as its text.
    // WHY a value type wrapping byte[] asks for the legacy text FIRST: its binary decoding accepts every cell, so it never
    // rejects the one text cell an earlier version wrote for, say, a Box<List<HBaseColumn<Optional<byte[]>>>> property
    // (["5:[1, 2]", "3:[3]"]). Only a cell that is EXACTLY such text is taken as one (see
    // parseLegacyVersionedText); the writer stores an array that is itself such text in the escaped form of its bytes (see
    // toVersionedValueBytes), which is canonical byte[] text and never this text, so every array this version writes still
    // reads back as itself.
    // A bare byte[] / ByteBuffer value type, and a wrapper of ByteBuffer, are NOT read that way: their cells have no escaped
    // form, so a legacy text cell cannot be told from the same bytes stored as a value, and such a cell reads as one version
    // holding the cell's bytes. For a wrapper of ByteBuffer the legacy cell (["5:", "3:"]) held version numbers without any
    // value: misreading it is accepted, because reading back a stored buffer as something else would be worse.
    private static Object decodeVersionedCell(final Cell cell, final CellDecoder<?> decoder, final Type<?> legacyType) {
        if (legacyType != null && isWrappedByteArrayType(decoder.type)) {
            final byte[] bytes = CellUtil.cloneValue(cell);
            final Object legacy = parseLegacyVersionedText(bytes, legacyType);

            if (legacy != null) {
                return legacy instanceof final Map<?, ?> map ? map.values() : legacy;
            }

            return HBaseColumn.valueOf(toBinaryValue(decoder.type, bytes, true), cell.getTimestamp());
        }

        try {
            return HBaseColumn.valueOf(decoder.decode(cell), cell.getTimestamp());
        } catch (final RuntimeException e) {
            if (legacyType == null) {
                throw e;
            }

            final Object legacy;

            try {
                // Merge in serialized order before invoking the destination's add/put. A custom set
                // could otherwise drop a version before the mapper can detect a comparator collision.
                legacy = TypedJson.readStored(getValueString(cell), orderedLegacyVersionedType(legacyType));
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
     * Decodes {@code bytes} as the one text cell earlier versions wrote for a versioned property of a generic bean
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
    // declared key type (decodeVersionedCell, VersionedColumn.add), as for every other cell of such a property. The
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

    // Preserve encounter order for merging aliases and for the exact text comparison on binary cells.
    // The destination container is filled separately once the winning versions are known.
    private static Type<?> orderedLegacyVersionedType(final Type<?> legacyType) {
        if (legacyType.isMap()) {
            final List<Type<?>> parameterTypes = ContainerTypes.arguments(legacyType);
            return N.typeOf("LinkedHashMap<" + parameterTypes.get(0).name() + ", " + parameterTypes.get(1).name() + ">");
        } else if (legacyType.isCollection()) {
            return N.typeOf("List<" + ContainerTypes.element(legacyType).name() + ">");
        }

        return legacyType;
    }

    // Postpone decoding and custom add calls until all aliases have been seen. Most histories
    // already occupy a contiguous slice of the result, including histories with many versions.
    private static final class VersionedColumn {
        private final Cell[] row;
        private final int start;
        private int size = 1;
        private List<Cell> scattered;
        private boolean needsMerge;
        private final PropertyColumn column;
        private final Collection<? super HBaseColumn<?>> collection;
        private final Map<Object, HBaseColumn<?>> map;

        VersionedColumn(final Cell first, final Cell[] row, final int start, final PropertyColumn column) {
            this.row = row;
            this.start = start;
            if (row == null) {
                scattered = new ArrayList<>(4);
                scattered.add(first);
            }
            this.column = column;

            if (column.keyKind != null) {
                map = newVersionedMap(column.property, column.keyKind);
                collection = null;
            } else {
                map = null;
                collection = newVersionedCollection(column.property.jsonXmlType.javaType());
            }
        }

        private Cell cellAt(final int offset) {
            return scattered == null ? row[start + offset] : scattered.get(offset);
        }

        void merge(final Cell cell, final int index) {
            if (!needsMerge && !CellUtil.matchingColumn(cellAt(0), cell)) {
                needsMerge = true;
            }
            add(cell, index);
        }

        void add(final Cell cell, final int index) {
            // Native results have strictly decreasing timestamps within a column.
            // A caller-built Result may repeat one, even after a different version.
            // Resolve those winners before decoding or filling an identity-keyed map.
            if (!needsMerge && cellAt(size - 1).getTimestamp() <= cell.getTimestamp()) {
                needsMerge = true;
            }
            if (scattered == null && index != start + size) {
                // Another column interrupted the run. Copy the prefix once and append
                // subsequent aliases or interleaved versions in encounter order.
                scattered = new ArrayList<>(Math.max(4, size + 1));
                for (int i = 0; i < size; i++) {
                    scattered.add(row[start + i]);
                }
            }
            if (scattered != null) {
                scattered.add(cell);
            }
            size++;
        }

        void assign(final Object owner) {
            final Class<?> type = column.property.jsonXmlType.javaType();
            final boolean queue = type == ArrayBlockingQueue.class;
            final Object values;
            if (queue || collection != null && (collection.getClass() == CopyOnWriteArrayList.class || collection.getClass() == CopyOnWriteArraySet.class)) {
                // A legacy cell can expand to several versions and aliases can collapse to one.
                // Buffer once to size a bounded queue exactly or avoid copying every prefix on add.
                final List<HBaseColumn<?>> buffer = new ArrayList<>(needsMerge ? Math.min(size, 64) : size);
                collect(buffer);
                if (queue) {
                    values = new ArrayBlockingQueue<>(Math.max(1, buffer.size()), false, buffer);
                } else {
                    collection.addAll(buffer);
                    values = collection;
                }
            } else {
                collect(collection);
                values = map != null ? map : collection;
            }

            // Finish unconditionally so all Immutable* containers (ImmutableList/Set/SortedSet/NavigableSet/Map/SortedMap/NavigableMap)
            // are wrapped cleanly while preserving any custom comparator such as VersionTextOrder.
            column.property.setPropValue(owner, RowContainers.finish(values, type));
        }

        private void collect(final Collection<? super HBaseColumn<?>> target) {
            if (size == 1) {
                final Object decoded = column.decode(cellAt(0));
                if (decoded instanceof final Collection<?> versions && versions.size() > 1) {
                    // A generated Put cannot write a timestamp twice. Apply the same last-value
                    // rule as a multi-cell merge, preserving the legacy order of distinct timestamps.
                    final Map<Long, HBaseColumn<?>> winners = LinkedHashMap.newLinkedHashMap(Math.min(versions.size(), 64));
                    addDecoded(versions, target, winners);
                    for (final HBaseColumn<?> winner : winners.values()) {
                        addVersion(winner, target, null);
                    }
                } else {
                    addDecoded(decoded, target, null);
                }
            } else if (column.legacyType != null) {
                collectPossiblySerialized(target);
            } else if (!needsMerge) {
                if (target != null && target.getClass() == ArrayList.class) {
                    ((ArrayList<?>) target).ensureCapacity(size);
                }
                for (int i = 0; i < size; i++) {
                    addDecoded(column.decode(cellAt(i)), target, null);
                }
            } else {
                // HBase sorts family and qualifier before timestamp. Compare the actual timestamps
                // before converting map keys, which may use identity rather than value equality.
                final Map<Long, Cell> winners = new TreeMap<>(Comparator.reverseOrder());
                for (int i = 0; i < size; i++) {
                    final Cell cell = cellAt(i);
                    winners.put(cell.getTimestamp(), cell);
                }
                for (final Cell winner : winners.values()) {
                    addDecoded(column.decode(winner), target, null);
                }
            }
        }

        private void collectPossiblySerialized(final Collection<? super HBaseColumn<?>> target) {
            // An old serialized container can appear after current cells of the very same qualifier.
            // Decode every alias, since a matching physical timestamp cannot rule out additional
            // versions in a serialized payload. An unreadable alias cannot safely be discarded.
            // Delay calls to custom collections until we know whether its embedded timestamps require
            // a merge. For current cells in one qualifier the prefix is already ordered, so skip the tree.
            final List<HBaseColumn<?>> current = needsMerge ? List.of() : new ArrayList<>(size);
            Map<Long, HBaseColumn<?>> winners = needsMerge ? new TreeMap<>(Comparator.reverseOrder()) : null;
            for (int i = 0; i < size; i++) {
                final Object decoded = column.decode(cellAt(i));
                if (winners == null) {
                    if (decoded instanceof final HBaseColumn<?> version) {
                        current.add(version);
                        continue;
                    }
                    winners = new TreeMap<>(Comparator.reverseOrder());
                    for (final HBaseColumn<?> version : current) {
                        winners.put(version.version(), version);
                    }
                }
                addDecoded(decoded, target, winners);
            }
            for (final HBaseColumn<?> winner : winners == null ? current : winners.values()) {
                addVersion(winner, target, null);
            }
        }

        private void addDecoded(final Object decoded, final Collection<? super HBaseColumn<?>> target, final Map<Long, HBaseColumn<?>> winners) {
            if (decoded instanceof final HBaseColumn<?> version) {
                addVersion(version, target, winners);
            } else {
                for (final Object element : (Collection<?>) decoded) {
                    if (element != null) {
                        addVersion((HBaseColumn<?>) element, target, winners);
                    }
                }
            }
        }

        private void addVersion(final HBaseColumn<?> version, final Collection<? super HBaseColumn<?>> target, final Map<Long, HBaseColumn<?>> winners) {
            if (winners != null) {
                winners.put(version.version(), version);
            } else if (map != null) {
                final HBaseColumn<?> previous = map.put(toVersionKey(version.version(), column.keyKind, column.property), version);
                if (previous != null && previous.version() != version.version()) {
                    throw new IllegalArgumentException("Versioned Map property '" + column.property.name + "' cannot distinguish timestamps "
                            + previous.version() + " and " + version.version());
                }
            } else if (!target.add(version)) {
                // A custom sorted set can compare only the payload or a truncated timestamp.
                // Preserve ordinary set deduplication, but never let it erase a distinct version.
                for (final Object existing : target) {
                    if (version.equals(existing)) {
                        return;
                    }
                }
                throw new IllegalArgumentException("Versioned collection property '" + column.property.name + "' rejected timestamp " + version.version());
            }
        }
    }

    private static Map<Object, HBaseColumn<?>> newVersionedMap(final PropInfo propInfo, final VersionKeyKind keyKind) {
        final Class<?> type = propInfo.jsonXmlType.javaType();
        Map<Object, HBaseColumn<?>> map = RowContainers.needsMapFactory(type) ? RowContainers.<Object, HBaseColumn<?>> mapFactory(type).apply(1)
                : N.newMap(type.asSubclass(Map.class));

        // WHY: the decimal texts of versions sort as text in a TreeMap ("10" before "9", "-1" after "-2"); a sorted property keeps
        // its entries in version order, as with Long keys. (A SortedMap class of the property's own keeps its natural order.)
        if (keyKind == VersionKeyKind.STRING) {
            if (map.getClass() == TreeMap.class) {
                map = new TreeMap<>(VersionTextOrder.INSTANCE);
            } else if (map.getClass() == ConcurrentSkipListMap.class) {
                map = new ConcurrentSkipListMap<>(VersionTextOrder.INSTANCE);
            }
        }

        return map;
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
        return ContainerTypes.arguments(propInfo.jsonXmlType).getFirst().javaType();
    }

    // WHY not cached in a ClassValue: the key classes are mostly JDK classes, and a ClassValue entry on a bootstrap class whose
    // value is loaded by this library's class loader keeps that loader reachable (JDK-8136353). The lookup is only a few
    // reference compares, and a mapper keeps its result (see PropertyColumn).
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

    // The order of a sorted versioned Map property with String or CharSequence keys: the decimal texts of versions (the keys
    // this executor makes) by version, then any other text in natural order. Consistent with equals: distinct version texts
    // are distinct versions.
    private static final class VersionTextOrder implements Comparator<Object>, Serializable {
        private static final long serialVersionUID = 1L;

        static final VersionTextOrder INSTANCE = new VersionTextOrder();

        @Override
        public int compare(final Object left, final Object right) {
            // Both String and CharSequence versioned map properties use this comparator.
            final String a = left instanceof final String s ? s : ((CharSequence) left).toString();
            final String b = right instanceof final String s ? s : ((CharSequence) right).toString();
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

    // The nested bean the property propInfo of entity holds, to be filled in place. A read-only field-backed property (a field
    // without a setter under @AccessFieldByMethod, the only field-backed property that is read-only) is read through its field.
    // WHY: its getter may return a copy (or build a new view on each call), which cannot be assigned back to the read-only
    // property, so every cell of the nested bean would be lost. Its getter is read only when the field cannot be made accessible.
    private static Object getHeldNestedBean(final PropInfo propInfo, final Object entity) {
        final Field field = propInfo.field;

        if (propInfo.isSkippedOnWrite() && field != null && !Modifier.isStatic(field.getModifiers())) {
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

    // The BeanInfo that the cells of the flattened nested bean propInfo (of class propEntityClass) are read with.
    // WHY the property's parameterized type, not just its class: for a generic nested bean (a Pair<String, Integer>, or a
    // Holder<T> whose T the entity binds) the class's BeanInfo types each type-variable property as its erasure, so a String
    // cell value would be stored into a property bound to Integer (heap pollution: ClassCastException where it is read). The
    // parameterized BeanInfo resolves them, as the JSON parser reads such a bean.
    // Only a fully concrete type is used: a wildcard or unresolved type variable keeps the class's BeanInfo.
    // AnyPut.create writes nested beans with the same BeanInfo, so both sides type a generic nested bean alike.
    // An open position with a bound counts as its bound (ContainerTypes.boundedBeanType): the B of a Box<List<Long>, ?>
    // (Box<A, B extends A>) is a List<Long>, where the class's BeanInfo types both A and B Object.
    static BeanInfo getNestedBeanInfo(final PropInfo propInfo, final Class<?> propEntityClass) {
        final java.lang.reflect.Type reflectType = ContainerTypes.boundedBeanType(propInfo.jsonXmlType);

        return reflectType instanceof ParameterizedType && isConcreteType(reflectType) ? ParserUtil.getBeanInfo(reflectType)
                : ParserUtil.getBeanInfo(propEntityClass);
    }

    // Reflection reports List<Long>[] as a GenericArrayType even though its component is fully specified.
    private static boolean isConcreteType(final java.lang.reflect.Type type) {
        if (type instanceof Class) {
            return true;
        } else if (type instanceof final GenericArrayType array) {
            return isConcreteType(array.getGenericComponentType());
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

    private static Collection<? super HBaseColumn<?>> newVersionedCollection(final Class<?> collectionClass) {
        if (collectionClass == ArrayBlockingQueue.class) {
            return null; // Construct after decoding, once the required capacity is known.
        }
        if (RowContainers.needsCollectionFactory(collectionClass) && collectionClass != CopyOnWriteArrayList.class
                && collectionClass != CopyOnWriteArraySet.class) {
            return RowContainers.newCollection(collectionClass, 1);
        }

        // Keep the factory's original instance and any seeded contents. Subclasses retain their per-cell add behavior.
        return N.newCollection(collectionClass.asSubclass(Collection.class));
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

    private final Map<Class<?>, HBaseMapper<?, ?>> mapperPool = new ConcurrentHashMap<>();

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
     * @Table(name = "users")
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

        HBaseMapper<?, ?> cached = mapperPool.get(targetEntityClass);
        if (cached == null) {
            checkMapperClass(targetEntityClass);
            final BeanInfo entityInfo = ParserUtil.getBeanInfo(targetEntityClass);
            if (entityInfo.tableName.isEmpty()) {
                throw new IllegalArgumentException("Entity class " + ClassUtil.getCanonicalClassName(targetEntityClass)
                        + " must be annotated with @Table (com.landawn.abacus.annotation, javax.persistence, or jakarta.persistence). "
                        + "Alternatively, use HBaseExecutor.mapper(Class<T> targetEntityClass, String tableName, NamingPolicy namingPolicy)");
            }

            // Keep reflection and class initialization outside the map lock. All callers return
            // the mapper that won publication, even on simultaneous first lookups.
            final HBaseMapper<T, K> created = mapper(targetEntityClass, entityInfo.tableName.get(), NamingPolicy.CAMEL_CASE);
            cached = mapperPool.putIfAbsent(targetEntityClass, created);
            if (cached == null) {
                return created;
            }
        }

        // The cache key is the exact Class<T> used at construction. K only constrains the caller's
        // row-key arguments and does not select a different mapper or codec.
        @SuppressWarnings("unchecked")
        final HBaseMapper<T, K> match = (HBaseMapper<T, K>) cached;
        return match;
    }

    private static void checkMapperClass(final Class<?> targetEntityClass) {
        N.checkArgument(Beans.isBeanClass(targetEntityClass), "{} is not an entity class with getter/setter method",
                ClassUtil.getCanonicalClassName(targetEntityClass));
        // An @Entity-annotated Map can pass the bean check, but the reader cannot map its entries.
        N.checkArgument(!Map.class.isAssignableFrom(targetEntityClass), "{} is a Map, not an entity class with getter/setter method",
                ClassUtil.getCanonicalClassName(targetEntityClass));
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
     * naming policy are recognized, so a mapper can read rows written with a different policy.
     * A cell written by only one property maps back to that property, even if its qualifier matches the
     * row key's name. When several properties can write the same cell, only one can read it back
     * (see {@link HBaseExecutor#toEntity(Result, Class)}).</p>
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

    /**
     * Tests whether the row identified by {@code rowKey} has any cells.
     *
     * <p>Converts the key with {@link #toRowKeyBytes(Object)} and checks a single {@link Get}.</p>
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
        return callTable(hbaseTableName, tableName, table -> table.exists(get));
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

        // A null array (a Table implementation or mock that returns none) is read as no results.
        final boolean[] flags = callTable(hbaseTableName, tableName, table -> N.nullToEmpty(table.exists(gets)));
        final List<Boolean> result = new ArrayList<>(flags.length);

        for (final boolean flag : flags) {
            result.add(flag);
        }

        return result;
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

    /**
     * Retrieves the row identified by {@code rowKey}.
     *
     * <p>Converts the key with {@link #toRowKeyBytes(Object)} and issues a single {@link Get}.</p>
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
        return callTable(hbaseTableName, tableName, table -> table.get(get));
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
     *         also if {@code gets} is {@code null}, or if the HBase client finds a {@code null} element in a list of several operations
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     * @throws NullPointerException if {@code gets} holds a single {@code null} operation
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

        return callTable(hbaseTableName, tableName, table -> N.toList(table.get(gets)));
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

    /**
     * Retrieves the row identified by {@code rowKey} and converts it to {@code targetType}.
     *
     * <p>Converts the key with {@link #toRowKeyBytes(Object)} and issues a single {@link Get}.</p>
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
     *         contains more than one cell, the target bean has invalid row-key metadata, or the HBase client finds a {@code null} element in
     *         a list of several operations
     * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
     * @throws NullPointerException if {@code gets} holds a single {@code null} operation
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
     * @return the converted object of the specified type, or the target type's default value
     *         (typically {@code null} for bean classes) when no row matches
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
     * @param family the name of the column family to scan
     * @return a lazy stream of HBase Results from the scan operation
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if the encoded family name is null, empty or longer than 127 bytes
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
     * @param family the name of the column family
     * @param qualifier the column qualifier
     * @return a lazy stream of HBase Results from the scan operation
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if the encoded family name is null, empty or longer than 127 bytes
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
     * @param family the column family as a byte array
     * @return a lazy stream of HBase Results from the scan operation
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if the encoded family name is null, empty or longer than 127 bytes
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
     * @param family the column family as a byte array
     * @param qualifier the column qualifier as a byte array
     * @return a lazy stream of HBase Results from the scan operation
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if the encoded family name is null, empty or longer than 127 bytes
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
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyScan} is {@code null}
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
     * <p>Failures opening the table or the scanner propagate as {@link UncheckedIOException} when the
     * stream is consumed; scanner iteration may propagate HBase's runtime wrappers for read failures.</p>
     *
     * @param tableName the name of the HBase table to scan
     * @param scan the Scan operation defining the scan parameters
     * @return a lazy, closable {@link Stream} of HBase {@link Result}s
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code scan} is {@code null}
     * @see Scan
     * @see Result
     * @see Stream
     */
    public Stream<Result> scan(final String tableName, final Scan scan) throws IllegalArgumentException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(scan, cs.scan);

        return scan(hbaseTableName, tableName, scan);
    }

    private Stream<Result> scan(final TableName hbaseTableName, final String tableName, final Scan scan) {
        // Null means unopened. Closing installs an empty iterator so even a previously
        // obtained handle cannot acquire resources after the close handler has run.
        final ObjIteratorEx<Result> lazyIter = new ObjIteratorEx<>() {
            private Table table;
            private ResultScanner scanner;
            private volatile Iterator<Result> iter;

            private Iterator<Result> ensureIterator() {
                final Iterator<Result> current = iter;
                if (current != null) {
                    return current;
                }

                final Table acquiredTable = getTable(hbaseTableName, tableName);
                ResultScanner acquiredScanner = null;
                boolean attached = false;
                try {
                    acquiredScanner = acquiredTable.getScanner(scan);
                    final Iterator<Result> opened = Objects.requireNonNull(acquiredScanner.iterator(), "scanner iterator");

                    // Close can run while the client is opening the scanner. Transfer both
                    // resources atomically, and perform all blocking driver calls outside the lock.
                    synchronized (this) {
                        if (iter == null) {
                            table = acquiredTable;
                            scanner = acquiredScanner;
                            iter = opened;
                            attached = true;
                        }
                        return iter;
                    }
                } catch (final IOException e) {
                    throw new UncheckedIOException(e);
                } finally {
                    if (!attached) {
                        closeScan(acquiredScanner, acquiredTable);
                    }
                }
            }

            @Override
            public boolean hasNext() throws RuntimeException {
                return ensureIterator().hasNext();
            }

            @Override
            public Result next() throws RuntimeException {
                final Iterator<Result> current = ensureIterator();

                // The iterator of a ResultScanner returns null, not a failure, once it is exhausted.
                if (!current.hasNext()) {
                    throw new NoSuchElementException("The scan has no more results");
                }

                return current.next();
            }

            @Override
            public void closeResource() {
                final ResultScanner acquiredScanner;
                final Table acquiredTable;
                synchronized (this) {
                    acquiredScanner = scanner;
                    acquiredTable = table;
                    scanner = null;
                    table = null;
                    iter = N.emptyIterator();
                }
                if (acquiredTable != null) {
                    closeScan(acquiredScanner, acquiredTable);
                }
            }
        };

        return Stream.of(lazyIter).onClose(lazyIter::closeResource);
    }

    private static void closeScan(final ResultScanner scanner, final Table table) {
        try {
            IOUtil.closeQuietly(scanner);
        } finally {
            IOUtil.closeQuietly(table);
        }
    }

    /**
     * Runs one blocking call on a newly acquired table and closes the table, whatever the outcome.
     *
     * @param <R> the result type
     * @param hbaseTableName the parsed table name
     * @param tableName the table name as given by the caller, for logging
     * @param call the call to run
     * @return the result of {@code call}
     * @throws UncheckedIOException if acquiring the table or running {@code call} fails with an {@link IOException}
     */
    private <R> R callTable(final TableName hbaseTableName, final String tableName, final Throwables.Function<Table, R, IOException> call)
            throws UncheckedIOException {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            return call.apply(table);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            closeQuietly(table);
        }
    }

    /**
     * Like {@link #callTable(TableName, String, Throwables.Function)}, for a call without a result.
     *
     * @param hbaseTableName the parsed table name
     * @param tableName the table name as given by the caller, for logging
     * @param call the call to run
     * @throws UncheckedIOException if acquiring the table or running {@code call} fails with an {@link IOException}
     */
    private void runOnTable(final TableName hbaseTableName, final String tableName, final Throwables.Consumer<Table, IOException> call)
            throws UncheckedIOException {
        callTable(hbaseTableName, tableName, table -> {
            call.accept(table);
            return null;
        });
    }

    /**
     * Like {@link #callTable(TableName, String, Throwables.Function)}, for the coprocessor calls that declare {@code Throwable}.
     *
     * @param <R> the result type
     * @param hbaseTableName the parsed table name
     * @param tableName the table name as given by the caller, for logging
     * @param call the call to run
     * @return the result of {@code call}
     * @throws UncheckedIOException if acquiring the table or running {@code call} fails with an {@link IOException}
     * @throws RuntimeException if {@code call} fails with any other exception, wrapped if it is a checked one
     * @throws Error if {@code call} throws an {@link Error}, which is propagated unchanged
     */
    private <R> R callCoprocessor(final TableName hbaseTableName, final String tableName, final Throwables.Function<Table, R, Throwable> call)
            throws UncheckedIOException, RuntimeException, Error {
        final Table table = getTable(hbaseTableName, tableName);

        try {
            return call.apply(table);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        } catch (final Error e) {
            throw e;
        } catch (final Throwable e) {
            throw ExceptionUtil.toRuntimeException(e, true);
        } finally {
            closeQuietly(table);
        }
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
     * @param family the name of the column family to scan
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a lazy stream of converted objects
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code targetType} is {@code null}, or the encoded family name is null, empty or longer than 127 bytes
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
     * @param family the name of the column family
     * @param qualifier the column qualifier
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a lazy stream of converted objects
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code targetType} is {@code null}, or the encoded family name is null, empty or longer than 127 bytes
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
     * @param family the column family as a byte array
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a lazy stream of converted objects
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code targetType} is {@code null}, or the encoded family name is null, empty or longer than 127 bytes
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
     * @param family the column family as a byte array
     * @param qualifier the column qualifier as a byte array
     * @param targetType the class to convert each result to; must not be {@code null}
     * @return a lazy stream of converted objects
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code targetType} is {@code null}, or the encoded family name is null, empty or longer than 127 bytes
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
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code anyScan} or {@code targetType} is {@code null}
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
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code scan} or {@code targetType} is {@code null}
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
        runOnTable(hbaseTableName, tableName, table -> table.put(put));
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

        runOnTable(hbaseTableName, tableName, table -> table.put(puts));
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

    /**
     * Deletes the row identified by {@code rowKey}.
     *
     * <p>Converts the key with {@link #toRowKeyBytes(Object)} and issues a single {@link Delete}.</p>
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
     * // Delete the latest version of one column (addColumns deletes every version)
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
        runOnTable(hbaseTableName, tableName, table -> table.delete(delete));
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
     *         also if {@code deletes} is {@code null}, or if the HBase client finds a {@code null} element in it (no delete is applied then)
     * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
     * @throws UnsupportedOperationException if HBase tries to remove successful deletions from a list that does not support removal
     * @see Delete
     */
    public void delete(final String tableName, final List<Delete> deletes)
            throws IllegalArgumentException, UncheckedIOException, UnsupportedOperationException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(deletes, cs.deletes);

        delete(hbaseTableName, tableName, deletes);
    }

    private void delete(final TableName hbaseTableName, final String tableName, final List<Delete> deletes) throws UncheckedIOException {
        if (deletes.isEmpty()) {
            return;
        }

        runOnTable(hbaseTableName, tableName, table -> table.delete(deletes));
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
     * // Delete the latest version of one column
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
     * executor.mutateRow("users", rm);   // all mutations applied atomically
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rm the AnyRowMutations containing the atomic mutations to perform; must not be {@code null}
     * @return the values returned by the {@code Increment} and {@code Append} operations in {@code rm}
     *         (see {@link #mutateRow(String, RowMutations)})
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rm} is {@code null} or contains no mutations
     * @throws UncheckedIOException if acquiring the table or applying the row mutations fails with an {@link IOException}
     * @see AnyRowMutations
     * @see #mutateRow(String, RowMutations)
     */
    public Result mutateRow(final String tableName, final AnyRowMutations rm) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        N.checkArgNotNull(rm, cs.rm);

        return mutateRow(hbaseTableName, tableName, rm.val());
    }

    /**
     * Performs multiple mutations atomically on a single row.
     *
     * <p>This method allows combining multiple {@link Put}, {@link Delete}, {@link Increment} and {@link Append}
     * operations on the same row into a single atomic operation. All mutations either succeed together or fail together.</p>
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
     * @return the values returned by the {@link Increment} and {@link Append} operations in {@code rm}, as the HBase client
     *         reports them; the client returns an empty result when there are none
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rm} is {@code null} or contains no mutations
     * @throws UncheckedIOException if acquiring the table or applying the row mutations fails with an {@link IOException}
     * @see RowMutations
     */
    public Result mutateRow(final String tableName, final RowMutations rm) throws IllegalArgumentException, UncheckedIOException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);
        N.checkArgNotNull(rm, cs.rm);

        return mutateRow(hbaseTableName, tableName, rm);
    }

    private Result mutateRow(final TableName hbaseTableName, final String tableName, final RowMutations rm)
            throws IllegalArgumentException, UncheckedIOException {
        // The client sends nothing for an empty batch and then fails to read the first of its results.
        N.checkArgument(!rm.getMutations().isEmpty(), "The row mutations must contain at least one mutation");

        return callTable(hbaseTableName, tableName, table -> table.mutateRow(rm));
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
        return callTable(hbaseTableName, tableName, table -> table.append(append));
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
        return callTable(hbaseTableName, tableName, table -> table.increment(increment));
    }

    /**
     * Atomically increments a single column's numeric value and returns the post-increment value.
     *
     * <p>{@code rowKey} is converted to bytes (see {@link HBaseExecutor}); {@code family} and
     * {@code qualifier} are encoded as UTF-8 bytes. If the cell does not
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
     * @param rowKey the row key (converted to bytes)
     * @param family the column family name (encoded as UTF-8)
     * @param qualifier the column qualifier name (encoded as UTF-8)
     * @param amount the amount to add (negative values decrement)
     * @return the value of the column after the increment
     * @throws IllegalArgumentException if the table name is invalid, the key is an HBase or {@code Any*} operation,
     *         the encoded key is null, empty or longer than 32,767 bytes, or the encoded family name is null,
     *         empty or longer than 127 bytes
     * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}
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
     * @param rowKey the row key (converted to bytes)
     * @param family the column family name (encoded as UTF-8)
     * @param qualifier the column qualifier name (encoded as UTF-8)
     * @param amount the amount to add (negative values decrement)
     * @param durability the durability level to use for the WAL write; must not be {@code null}
     * @return the value of the column after the increment
     * @throws IllegalArgumentException if the table name is invalid, the key is an HBase or {@code Any*} operation,
     *         the encoded key is null, empty or longer than 32,767 bytes, the encoded family name is null,
     *         empty or longer than 127 bytes, or {@code durability} is {@code null}
     * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}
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
     * {@code rowKey} is still converted to bytes. The cell must hold an 8-byte long counter, not
     * the decimal text {@code put} writes for a number (see {@link #increment(String, Increment)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long newValue = executor.incrementColumnValue(
     *         "users", "user123", Bytes.toBytes("stats"), Bytes.toBytes("login_count"), 1);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key (converted to bytes)
     * @param family the column family bytes (used as-is)
     * @param qualifier the column qualifier bytes (used as-is)
     * @param amount the amount to add (negative values decrement)
     * @return the value of the column after the increment
     * @throws IllegalArgumentException if the table name is invalid, the key is an HBase or {@code Any*} operation,
     *         the encoded key is null, empty or longer than 32,767 bytes, or the encoded family name is null,
     *         empty or longer than 127 bytes
     * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}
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
        final byte[] key = AnyMutation.checkRowLength(N.checkArgNotEmpty(toNonNullRowKeyBytes(rowKey), cs.rowKey));
        AnyOperation.checkFamily(family);

        return callTable(hbaseTableName, tableName, table -> table.incrementColumnValue(key, family, qualifier, amount));
    }

    /**
     * Byte-array variant of
     * {@link #incrementColumnValue(String, Object, String, String, long, Durability)}.
     *
     * <p>{@code family} and {@code qualifier} are passed through to HBase unchanged;
     * {@code rowKey} is still converted to bytes. The cell must hold an 8-byte long counter, not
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
     * @param rowKey the row key (converted to bytes)
     * @param family the column family bytes (used as-is)
     * @param qualifier the column qualifier bytes (used as-is)
     * @param amount the amount to add (negative values decrement)
     * @param durability the durability level to use for the WAL write; must not be {@code null}
     * @return the value of the column after the increment
     * @throws IllegalArgumentException if the table name is invalid, the key is an HBase or {@code Any*} operation,
     *         the encoded key is null, empty or longer than 32,767 bytes, the encoded family name is null,
     *         empty or longer than 127 bytes, or {@code durability} is {@code null}
     * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}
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
        final byte[] key = AnyMutation.checkRowLength(N.checkArgNotEmpty(toNonNullRowKeyBytes(rowKey), cs.rowKey));
        AnyOperation.checkFamily(family);
        N.checkArgNotNull(durability, cs.durability);

        return callTable(hbaseTableName, tableName, table -> table.incrementColumnValue(key, family, qualifier, amount, durability));
    }

    /**
     * Returns a {@link CoprocessorRpcChannel} for the region hosting {@code rowKey}.
     *
     * <p>The channel is created by a short-lived {@link Table} that is closed before this
     * method returns; the returned channel itself drives subsequent RPCs through the
     * shared {@link Connection}, so the closed table does not affect channel usage.</p>
     *
     * <p>{@code rowKey} is converted to bytes (see {@link HBaseExecutor}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * CoprocessorRpcChannel channel = executor.coprocessorService("users", "user123");
     * MyService.BlockingInterface service = MyService.newBlockingStub(channel);
     * MyResponse response = service.myMethod(null, request);
     * }</pre>
     *
     * @param tableName the name of the HBase table
     * @param rowKey the row key identifying the target region (converted to bytes); must not be {@code null}
     * @return a CoprocessorRpcChannel pointed at the region hosting {@code rowKey}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code rowKey} is {@code null}, an empty value wrapper (no byte representation), an HBase operation or {@code Any*} wrapper
     * @throws UncheckedIOException if acquiring the table fails with an {@link IOException}
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see CoprocessorRpcChannel
     */
    public CoprocessorRpcChannel coprocessorService(final String tableName, final Object rowKey)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return coprocessorService(hbaseTableName, tableName, rowKey);
    }

    private CoprocessorRpcChannel coprocessorService(final TableName hbaseTableName, final String tableName, final Object rowKey)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException {
        final byte[] rowKeyBytes = toNonNullRowKeyBytes(rowKey);

        // The returned channel uses the Connection, not the Table, so the Table can be closed first.
        return callTable(hbaseTableName, tableName, table -> table.coprocessorService(rowKeyBytes));
    }

    /**
     * Invokes a coprocessor {@link Service} on every region from the region containing
     * {@code startRowKey} through the region containing {@code endRowKey}, inclusive, and
     * returns the per-region results.
     *
     * <p>{@code startRowKey} and {@code endRowKey} are converted to bytes (see {@link HBaseExecutor}).
     * The underlying {@link Table} is closed in a {@code finally} block.</p>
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
     * @param service the service interface class; must not be {@code null}
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param callable the per-region callable to execute; must not be {@code null}
     * @return a map from region name bytes to the result returned by {@code callable} for that region
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code service} or {@code callable} is {@code null}, or {@code startRowKey} or {@code endRowKey} is an HBase operation or
     *         {@code Any*} wrapper, or if the bytes of {@code startRowKey} sort after those of a nonempty {@code endRowKey} (keys are compared as
     *         bytes, so the number {@code 9} sorts after {@code 10})
     * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
     * @throws RuntimeException if converting a row-range boundary to bytes fails, or the coprocessor invocation throws a
     *         {@code RuntimeException} (propagated unchanged) or a checked exception other than {@link IOException} (wrapped)
     * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
     * @see Service
     * @see Batch.Call
     */
    public <T extends Service, R> Map<byte[], R> coprocessorService(final String tableName, final Class<T> service, final Object startRowKey,
            final Object endRowKey, final Batch.Call<T, R> callable) throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return coprocessorService(hbaseTableName, tableName, service, startRowKey, endRowKey, callable);
    }

    private <T extends Service, R> Map<byte[], R> coprocessorService(final TableName hbaseTableName, final String tableName, final Class<T> service,
            final Object startRowKey, final Object endRowKey, final Batch.Call<T, R> callable)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
        N.checkArgNotNull(service, cs.service);
        N.checkArgNotNull(callable, cs.callable);
        final byte[] startKeyBytes = toRowKeyBytes(startRowKey);
        final byte[] endKeyBytes = toRowKeyBytes(endRowKey);

        return callCoprocessor(hbaseTableName, tableName, table -> table.coprocessorService(service, startKeyBytes, endKeyBytes, callable));
    }

    /**
     * Invokes a coprocessor {@link Service} on every region from the region containing
     * {@code startRowKey} through the region containing {@code endRowKey}, inclusive,
     * delivering each per-region result to {@code callback} as it becomes available.
     *
     * <p>{@code startRowKey} and {@code endRowKey} are converted to bytes (see {@link HBaseExecutor}).
     * The underlying {@link Table} is closed in a {@code finally} block.</p>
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
     * @param service the service interface class; must not be {@code null}
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param callable the per-region callable to execute; must not be {@code null}
     * @param callback the callback that receives each region's result; must not be {@code null}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code service}, {@code callable} or {@code callback} is {@code null}, or {@code startRowKey} or {@code endRowKey} is an
     *         HBase operation or {@code Any*} wrapper, or if the bytes of {@code startRowKey} sort after those of a nonempty
     *         {@code endRowKey} (keys are compared as bytes, so the number {@code 9} sorts after {@code 10})
     * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
     * @throws RuntimeException if converting a row-range boundary to bytes fails, or the coprocessor invocation throws a
     *         {@code RuntimeException} (propagated unchanged) or a checked exception other than {@link IOException} (wrapped)
     * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
     * @see Service
     * @see Batch.Call
     * @see Batch.Callback
     */
    public <T extends Service, R> void coprocessorService(final String tableName, final Class<T> service, final Object startRowKey, final Object endRowKey,
            final Batch.Call<T, R> callable, final Batch.Callback<R> callback) throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        coprocessorService(hbaseTableName, tableName, service, startRowKey, endRowKey, callable, callback);
    }

    private <T extends Service, R> void coprocessorService(final TableName hbaseTableName, final String tableName, final Class<T> service,
            final Object startRowKey, final Object endRowKey, final Batch.Call<T, R> callable, final Batch.Callback<R> callback)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
        N.checkArgNotNull(service, cs.service);
        N.checkArgNotNull(callable, cs.callable);
        N.checkArgNotNull(callback, cs.callback);
        final byte[] startKeyBytes = toRowKeyBytes(startRowKey);
        final byte[] endKeyBytes = toRowKeyBytes(endRowKey);

        callCoprocessor(hbaseTableName, tableName, table -> {
            table.coprocessorService(service, startKeyBytes, endKeyBytes, callable, callback);
            return null;
        });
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
     * @param methodDescriptor the Protocol Buffers method descriptor; must not be {@code null}
     * @param request the Protocol Buffers request message; must not be {@code null}
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param responsePrototype the prototype for the response message; must not be {@code null}
     * @return a map of region names (byte arrays) to their corresponding response messages
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code methodDescriptor}, {@code request} or {@code responsePrototype} is {@code null}, or {@code startRowKey} or
     *         {@code endRowKey} is an HBase operation or {@code Any*} wrapper, or if the bytes of {@code startRowKey} sort after those of a
     *         nonempty {@code endRowKey} (keys are compared as bytes, so the number {@code 9} sorts after {@code 10})
     * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
     * @throws RuntimeException if converting a row-range boundary to bytes fails, or the coprocessor invocation throws a
     *         {@code RuntimeException} (propagated unchanged) or a checked exception other than {@link IOException} (wrapped)
     * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
     * @see Message
     * @see Descriptors.MethodDescriptor
     */
    public <R extends Message> Map<byte[], R> batchCoprocessorService(final String tableName, final Descriptors.MethodDescriptor methodDescriptor,
            final Message request, final Object startRowKey, final Object endRowKey, final R responsePrototype)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        return batchCoprocessorService(hbaseTableName, tableName, methodDescriptor, request, startRowKey, endRowKey, responsePrototype);
    }

    private <R extends Message> Map<byte[], R> batchCoprocessorService(final TableName hbaseTableName, final String tableName,
            final Descriptors.MethodDescriptor methodDescriptor, final Message request, final Object startRowKey, final Object endRowKey,
            final R responsePrototype) throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
        N.checkArgNotNull(methodDescriptor, cs.methodDescriptor);
        N.checkArgNotNull(request, cs.request);
        N.checkArgNotNull(responsePrototype, cs.responsePrototype);
        final byte[] startKeyBytes = toRowKeyBytes(startRowKey);
        final byte[] endKeyBytes = toRowKeyBytes(endRowKey);

        return callCoprocessor(hbaseTableName, tableName,
                table -> table.batchCoprocessorService(methodDescriptor, request, startKeyBytes, endKeyBytes, responsePrototype));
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
     * @param methodDescriptor the Protocol Buffers method descriptor; must not be {@code null}
     * @param request the Protocol Buffers request message; must not be {@code null}
     * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
     * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
     * @param responsePrototype the prototype for the response message; must not be {@code null}
     * @param callback the callback to receive response messages from each region; must not be {@code null}
     * @throws IllegalArgumentException if {@code tableName} is {@code null}, empty or violates HBase's namespace or table-qualifier naming rules;
     *         also if {@code methodDescriptor}, {@code request}, {@code responsePrototype} or {@code callback} is {@code null}, or
     *         {@code startRowKey} or {@code endRowKey} is an HBase operation or {@code Any*} wrapper, or if the bytes of {@code startRowKey}
     *         sort after those of a nonempty {@code endRowKey} (keys are compared as bytes, so the number {@code 9} sorts after {@code 10})
     * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
     * @throws RuntimeException if converting a row-range boundary to bytes fails, or the coprocessor invocation throws a
     *         {@code RuntimeException} (propagated unchanged) or a checked exception other than {@link IOException} (wrapped)
     * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
     * @see Message
     * @see Descriptors.MethodDescriptor
     * @see Batch.Callback
     */
    public <R extends Message> void batchCoprocessorService(final String tableName, final Descriptors.MethodDescriptor methodDescriptor, final Message request,
            final Object startRowKey, final Object endRowKey, final R responsePrototype, final Batch.Callback<R> callback)
            throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
        N.checkArgNotNull(tableName, cs.tableName);
        final TableName hbaseTableName = TableName.valueOf(tableName);

        batchCoprocessorService(hbaseTableName, tableName, methodDescriptor, request, startRowKey, endRowKey, responsePrototype, callback);
    }

    private <R extends Message> void batchCoprocessorService(final TableName hbaseTableName, final String tableName,
            final Descriptors.MethodDescriptor methodDescriptor, final Message request, final Object startRowKey, final Object endRowKey,
            final R responsePrototype, final Batch.Callback<R> callback) throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
        N.checkArgNotNull(methodDescriptor, cs.methodDescriptor);
        N.checkArgNotNull(request, cs.request);
        N.checkArgNotNull(responsePrototype, cs.responsePrototype);
        N.checkArgNotNull(callback, cs.callback);
        final byte[] startKeyBytes = toRowKeyBytes(startRowKey);
        final byte[] endKeyBytes = toRowKeyBytes(endRowKey);

        callCoprocessor(hbaseTableName, tableName, table -> {
            table.batchCoprocessorService(methodDescriptor, request, startKeyBytes, endKeyBytes, responsePrototype, callback);
            return null;
        });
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
     * {@code Increment}, {@code Append} or {@code RowMutations}, as well as {@code incrementColumnValue}, rejects it with
     * {@code IllegalArgumentException}. Coprocessor row arguments pass it through to the HBase client unchanged, and a scan
     * bound or row prefix treats it as unbounded.</p>
     *
     * <p>Converts like {@link #toRawBytes(Object)}, except that an HBase operation ({@link Operation} or {@link Row},
     * such as a {@link Get}, {@link Put}, {@link Delete}, {@link Scan} or {@link RowMutations}) or an {@code Any*} wrapper
     * ({@code AnyGet}, {@code AnyPut}, {@code AnyScan}, {@code AnyRowMutations} and the like) is rejected: it is not a
     * row-key value. So is one that a present value wrapper ({@code java.util.Optional}, {@code u.Optional},
     * {@code u.Nullable} or {@link Holder}, also nested) holds, since a wrapper converts as the value it holds, and a
     * collection or array with such an element. Every
     * {@code Object} row key of this package goes through this helper (the {@code Any*.of(Object...)} factories, the
     * {@code AnyScan} row bounds and prefixes, and this executor's {@code incrementColumnValue} and coprocessor row
     * arguments).</p>
     *
     * @param rowKey the row key value; may be {@code null}
     * @return the bytes for the row key, or {@code null} if {@code rowKey} is {@code null}, an empty value wrapper
     *         (see {@link #isEmptyValueWrapper(Object)}) or a present wrapper holding, possibly through further wrappers, an
     *         empty one (such as {@code Optional.of(Optional.empty())})
     * @throws IllegalArgumentException if {@code rowKey} is, or is a present value wrapper holding, an HBase operation or an
     *         {@code Any*} wrapper, or a collection or array with one as an element
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #toRawBytes(Object)
     */
    static byte[] toRowKeyBytes(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        return toRowKeyBytesFromUnwrapped(rowKey, ValueWrappers.unwrap(rowKey));
    }

    static byte[] toRowKeyBytesFromUnwrapped(final Object rowKey, final Object held) throws IllegalArgumentException, RuntimeException {
        // The string form of an operation is bean JSON that does not even contain its row. Converting it would silently read,
        // write or delete an unrelated row (for example with AnyGet.of((Object) anyGet)), so it is rejected. So is a batch of
        // operations, which an of(Object) factory accepts as well. Collections of ordinary values are valid structured keys.
        if (held instanceof final Collection<?> values) {
            // A collection can expose a single iterator even when it reports its size. Serializing the original
            // after a validation pass would send the operation to "[]". Keep special codecs (e.g. multisets) intact.
            final List<Object> key = values instanceof List || N.typeOf(values.getClass()).isCollection() ? new ArrayList<>() : null;
            for (final Object value : values) {
                checkRowKeyValue(rowKey, ValueWrappers.unwrap(value));
                if (key != null) {
                    key.add(value);
                }
            }
            if (key != null) {
                return rawBytesOf(key);
            }
        } else if (held instanceof final Object[] values) {
            for (final Object value : values) {
                checkRowKeyValue(rowKey, ValueWrappers.unwrap(value));
            }
        } else {
            checkRowKeyValue(rowKey, held);
        }

        // Raw, not toValueBytes: a row is never read with legacy-text decoding (see readBean), so the cell escape must not
        // apply. It would also give a wrapped empty key the same row ("[]") as a wrapped {'[', ']'} key.
        return rawBytesOf(held);
    }

    private static void checkRowKeyValue(final Object rowKey, final Object value) {
        if (value instanceof Operation || value instanceof Row || value instanceof AnyOperation) {
            throw new IllegalArgumentException("Cannot use " + ClassUtil.getCanonicalClassName(value.getClass())
                    + (value == rowKey ? "" : " held by " + ClassUtil.getCanonicalClassName(rowKey.getClass()))
                    + " as a row key: it is an HBase operation, not a row-key value. Pass its row (for example getRow()) instead");
        }
    }

    // For callers that hand the bytes to an HBase constructor that fails with a NullPointerException on null
    // (Append/Delete/Increment/Put(byte[]...)). An empty value wrapper passes the null check on the key itself but converts
    // to null bytes, so the bytes are checked too.
    static byte[] toNonNullRowKeyBytes(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(rowKey, cs.rowKey);

        return toNonNullRowKeyBytesFromUnwrapped(rowKey, ValueWrappers.unwrap(rowKey));
    }

    static byte[] toNonNullRowKeyBytesFromUnwrapped(final Object rowKey, final Object held) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(rowKey, cs.rowKey);

        final byte[] row = toRowKeyBytesFromUnwrapped(rowKey, held);

        if (row == null) {
            throw new IllegalArgumentException("Row key has no byte representation (an empty value wrapper converts to no bytes)");
        }

        return row;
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
        final Object held = ValueWrappers.unwrap(value);

        return held != value && held instanceof final byte[] bytes ? escapeLegacyByteArrayText(bytes) : rawBytesOf(held);
    }

    /**
     * Converts the value of an entity property (or of one version of a versioned property) declared as {@code declaredType}
     * to the bytes of its cell: the write-side mirror of the cell read ({@code CellDecoder}) for the same type.
     *
     * <p>A type with its own codec ({@code @Type}, {@code XML<...>}, {@code List<Base64Encoded>}) supplies the text of the cell,
     * since the read parses it with that codec, also for the keys, values and elements of maps, multimaps, multisets, entries
     * and {@code Iterable} properties. If two keys coincide after codec conversion the put fails with
     * {@link IllegalArgumentException}. {@code JSON<X>} counts as {@code X}. The read ignores the codec of a binary or
     * {@code Number} value, and a codec cannot format a value of another class; these convert as follows.</p>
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
    // The declared type decides, not the value's runtime class (as toValueBytes(Object) must use), because the reader decides
    // by it whether to decode legacy text: escaping the byte[] of an Optional<Object> property would store text that is read
    // back as that text.
    static byte[] toValueBytes(final Object value, final Type<?> declaredType) throws RuntimeException {
        final Object held = ValueWrappers.unwrap(value);

        if (held instanceof final byte[] bytes) {
            return isWrappedByteArrayType(declaredType) ? escapeLegacyByteArrayText(bytes) : bytes;
        } else if (held == null || held instanceof ByteBuffer || declaredType == null) {
            return rawBytesOf(held);
        }

        final CellCodec cellCodec = CELL_CODECS.resolve(declaredType, HBaseExecutor::cellCodecOf);
        Type<?> codec = cellCodec.type();
        if (codec == DEFAULT_TEXT) {
            return rawBytesOf(held);
        } else if (cellCodec.codecTexts() != null) {
            return rawBytesOf(cellCodec.codecTexts().apply(held));
        }

        // Descend value and type together: the codec may be that of the held value or, declared for a whole Optional, take the
        // Optional itself.
        Object content = value;
        while (isObjectWrapperClass(codec.javaType()) && !codec.parameterTypes().isEmpty() && !isOwnCodec(codec)) {
            codec = codec.parameterTypes().getFirst();
            content = ValueWrappers.isObjectWrapper(content) ? ValueWrappers.contentOf(content) : content;
        }

        if (!isInstance(codec.javaType(), content)) {
            return rawBytesOf(held);
        }

        final String text = stringOf(codec, content);
        return text == null ? null : Bytes.toBytes(text); // NOSONAR
    }

    /**
     * Converts the value of one version of a versioned property (top-level or nested bean) to the bytes of its cell: like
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
    // The reader takes a cell that is exactly the legacy text of the whole property (the eight bytes "5:[1, 2]" for a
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
    // The reader of a wrapper-of-byte[] cell (toBinaryValue) decodes a cell that is exactly canonical legacy text, to keep
    // reading what earlier versions wrote, and reads an empty cell as an empty inner wrapper. Stored raw, an array that happens
    // to be such text (the six bytes of "[1, 2]") would read back as another value. Written in the text form of its bytes, the
    // reader's single decoding step returns the original array, and no two arrays share a cell.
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
     * {@code null}. Otherwise {@code null} converts to {@code null}, a {@code byte[]} to itself, a
     * {@link ByteBuffer} to a copy of its remaining bytes, a {@link String} to its UTF-8 bytes and any other value to the
     * UTF-8 bytes of its {@code N.stringOf} form ({@code null} if it has none).</p>
     *
     * @param value the value to convert; may be {@code null}
     * @return the byte representation, or {@code null} if {@code value} is {@code null}, an empty value wrapper or its string
     *         form is {@code null}
     * @throws RuntimeException if converting {@code value} to bytes invokes a failing string conversion
     */
    static byte[] toRawBytes(final Object value) throws RuntimeException {
        // Unwrap first: N.stringOf would convert a wrapped byte[] to its text ("[97, 98, 99]") and a wrapped ByteBuffer to
        // nothing. Any other held value has the same string form as its wrapper.
        return rawBytesOf(ValueWrappers.unwrap(value));
    }

    private static byte[] rawBytesOf(final Object held) {
        if (held == null) {
            return null; // NOSONAR
        } else if (held instanceof final byte[] bytes) {
            return bytes;
        } else if (held instanceof final ByteBuffer buffer) {
            final byte[] bytes = new byte[buffer.remaining()];
            buffer.get(buffer.position(), bytes);
            return bytes;
        } else if (held instanceof final String str) {
            return Bytes.toBytes(str);
        }

        // Empty primitive optionals have no string form.
        final String str = N.stringOf(held);
        return str == null ? null : Bytes.toBytes(str); // NOSONAR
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
        } else if (ValueWrappers.isObjectWrapper(value)) {
            return ValueWrappers.contentOf(value) == null;
        } else if (value instanceof java.util.OptionalInt optional) {
            return optional.isEmpty();
        } else if (value instanceof java.util.OptionalLong optional) {
            return optional.isEmpty();
        } else if (value instanceof java.util.OptionalDouble optional) {
            return optional.isEmpty();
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
    // An empty cell reads back as every wrapper level present down to the innermost one, which holds what the innermost element
    // type reads from "" (see CellDecoder). Written for Optional.of(Optional.empty()) of an Optional<Optional<String>>
    // property, it would read back as Optional.of(Optional.of("")). So the value is written only if reading an empty cell of the
    // declared type gives it back. That is computed only for a value that holds an empty wrapper, which is rare.
    static boolean isSkippedValue(final Object value, final Type<?> declaredType) {
        if (isEmptyValueWrapper(value)) {
            return true;
        }

        final Object held = ValueWrappers.unwrap(value);

        if (held == value || (held != null && !isEmptyValueWrapper(held))) {
            return false;
        }

        final Object emptyCellValue;

        try {
            // Match the read path so nested wrappers over abstract types such as Optional<Optional<Number>>
            // or Holder<Holder<Number>> are not wrongly skipped.
            final CellDecoder<?> decoder = CellDecoder.of(declaredType);
            emptyCellValue = decoder.binary ? toBinaryValue(declaredType, N.EMPTY_BYTE_ARRAY, true) : decoder.decodeText(Strings.EMPTY, false);
        } catch (final RuntimeException e) {
            return true; // the empty cell would not even read back
        }

        return !holdsNoValueLike(value, emptyCellValue);
    }

    // Whether `read` is `written`, a wrapper that holds, through present wrappers, an empty one: the same wrapper class at every
    // level, present where `written` is present and empty (see isEmptyValueWrapper) where `written` is empty.
    private static boolean holdsNoValueLike(final Object written, final Object read) {
        Object expected = written;
        Object actual = read;

        while (expected != null && actual != null && expected.getClass() == actual.getClass()) {
            if (isEmptyValueWrapper(expected)) {
                return isEmptyValueWrapper(actual);
            }

            expected = ValueWrappers.contentOf(expected);
            actual = ValueWrappers.contentOf(actual);
        }

        return false;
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
     * try (HBaseExecutor executor = new HBaseExecutor(connection)) {
     *     // Perform HBase operations.
     * }
     * }</pre>
     *
     * @throws IOException if closing {@link Admin} or {@link Connection} fails. If both fail with distinct
     *         exceptions, the admin failure is thrown and the connection failure is attached as suppressed.
     * @throws RuntimeException if either resource throws a runtime exception while closing
     * @throws Error if either resource throws an error while closing
     */
    @Override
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
            if (!conn.isClosed()) {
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
        private final TableName hbaseTableName;
        private final Class<T> targetEntityClass;
        private final String rowKeyPropName;
        private final NamingPolicy namingPolicy;

        /**
         * Constructs an {@code HBaseMapper} for {@code targetEntityClass} bound to
         * {@code tableName} on the given executor.
         *
         * <p>Instances are normally obtained via {@link HBaseExecutor#mapper(Class)} or
         * {@link HBaseExecutor#mapper(Class, String, NamingPolicy)} rather than constructed
         * directly. The entity class must be a JavaBean class with a writable row-key property
         * (either registered through {@link HBaseExecutor#registerRowKeyProperty(Class, String)}
         * or a single {@code @Id}-annotated or conventional {@code id} property).</p>
         *
         * @param targetEntityClass the entity class this mapper handles
         * @param hbaseExecutor the executor that performs the underlying HBase operations
         * @param tableName the HBase table name to bind this mapper to; must not be {@code null}, empty,
         *        or violate HBase's namespace or table-qualifier naming rules
         * @param namingPolicy the naming policy for column name conversion; {@code null} maps to {@link NamingPolicy#CAMEL_CASE}
         * @throws IllegalArgumentException if {@code targetEntityClass} is {@code null}, is not a bean class (a {@link Map}, even an
         *         {@code @Entity}-annotated {@code Map} subclass, is not one), or has missing, multiple, or unsupported row-key
         *         metadata; if {@code hbaseExecutor} is {@code null}; or if {@code tableName} is {@code null}, empty, or violates
         *         HBase's table naming rules
         */
        HBaseMapper(final Class<T> targetEntityClass, final HBaseExecutor hbaseExecutor, final String tableName, final NamingPolicy namingPolicy)
                throws IllegalArgumentException {
            N.checkArgNotNull(targetEntityClass, cs.targetEntityClass);
            checkMapperClass(targetEntityClass);

            // Resolve row-key metadata eagerly so invalid/unsupported row keys fail at mapper creation,
            // while honoring properties registered through registerRowKeyProperty.
            final RowKey rowKey = resolveRowKey(targetEntityClass);

            if (rowKey.name == null) {
                throw new IllegalArgumentException("No or multiple ids: " + QueryUtil.idPropNames(targetEntityClass) + " defined/annotated in class: "
                        + ClassUtil.getCanonicalClassName(targetEntityClass));
            }

            N.checkArgNotNull(hbaseExecutor, cs.hbaseExecutor);
            N.checkArgNotEmpty(tableName, cs.tableName);
            final TableName parsedTableName = TableName.valueOf(tableName);

            this.hbaseExecutor = hbaseExecutor;
            this.tableName = tableName;
            this.hbaseTableName = parsedTableName;
            this.targetEntityClass = targetEntityClass;
            rowKeyPropName = rowKey.name;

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
         *         {@link HBaseExecutor}) or its byte representation is {@code null}, empty or exceeds 32,767 bytes
         * @throws RuntimeException if converting a row key to bytes invokes a failing string conversion
         * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
         */
        public boolean exists(final K rowKey) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            return hbaseExecutor.exists(hbaseTableName, tableName, new Get(toRowKeyBytes(rowKey)));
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
         *         {@link HBaseExecutor}) or its byte representation is {@code null}, empty or exceeds 32,767 bytes
         * @throws RuntimeException if converting a row key to bytes invokes a failing string conversion
         * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
         */
        public List<Boolean> exists(final Collection<? extends K> rowKeys) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            return hbaseExecutor.exists(hbaseTableName, tableName, getsFor(rowKeys));
        }

        private static List<Get> getsFor(final Collection<?> rowKeys) {
            if (N.isEmpty(rowKeys)) {
                return N.emptyList();
            }

            final List<Get> gets = new ArrayList<>(rowKeys.size());
            for (final Object rowKey : rowKeys) {
                gets.add(new Get(toRowKeyBytes(rowKey)));
            }
            return gets;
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
         *         {@link HBaseExecutor}) or its byte representation is {@code null}, empty or exceeds 32,767 bytes; also
         *         if preparing the target entity's row-key metadata finds an unsupported property type or a missing getter or setter
         * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
         * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
         */
        public T get(final K rowKey) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            return toValue(hbaseExecutor.get(hbaseTableName, tableName, new Get(toRowKeyBytes(rowKey))), targetEntityClass);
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
         *         {@link HBaseExecutor}) or its byte representation is {@code null}, empty or exceeds 32,767 bytes; also
         *         if preparing the target entity's row-key metadata finds an unsupported property type or a missing getter or setter
         * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
         * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
         */
        public List<T> get(final Collection<? extends K> rowKeys) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            return toList(hbaseExecutor.get(hbaseTableName, tableName, getsFor(rowKeys)), targetEntityClass);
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
         *         a version is negative or incompatible with its map's key type, a family exceeds 127 bytes,
         *         distinct map keys become equal after codec conversion,
         *         or two values would write the same family, qualifier and timestamp. Also thrown for empty mutations
         *         and cells exceeding the configured maximum KeyValue size
         * @throws NullPointerException if a versioned column collection or map contains a {@code null}
         *         {@code HBaseColumn}
         * @throws RuntimeException if reading an entity property or converting its row key or column values to bytes fails
         * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
         */
        public void put(final T entityToPut) throws IllegalArgumentException, NullPointerException, RuntimeException, UncheckedIOException {
            N.checkArgNotNull(entityToPut, cs.entityToPut);

            hbaseExecutor.put(hbaseTableName, tableName, AnyPut.create(entityToPut, namingPolicy).val());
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
         *         representation), empty or exceeds 32,767 bytes, a version is negative or incompatible with its map's key type,
         *         a family exceeds 127 bytes, distinct map keys become equal after codec conversion, or two values
         *         of one entity would write the same family, qualifier and timestamp.
         *         Also thrown for empty mutations and cells exceeding the configured maximum KeyValue size
         * @throws NullPointerException if a versioned column collection or map contains a {@code null}
         *         {@code HBaseColumn}
         * @throws RuntimeException if reading an entity property or converting its row key or column values to bytes fails
         * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
         */
        public void put(final Collection<? extends T> entitiesToPut)
                throws IllegalArgumentException, NullPointerException, RuntimeException, UncheckedIOException {
            N.checkArgNotNull(entitiesToPut, cs.entitiesToPut);

            hbaseExecutor.put(hbaseTableName, tableName, AnyPut.toPut(entitiesToPut, namingPolicy));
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
         *         byte representation of its row-key value is empty or exceeds 32,767 bytes
         * @throws RuntimeException if reading an entity's row-key property or converting its value to bytes fails
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         */
        public void delete(final T entityToDelete) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            N.checkArgNotNull(entityToDelete, cs.entityToDelete);

            deleteByRowKey(getRowKey(entityToDelete, getRowKeyGetMethod(entityToDelete.getClass())));
        }

        // Must read the property that put(entity) writes the row key from (AnyPut.create), or delete(entity) would remove a
        // different row. That is resolved per runtime class (a subclass can have its own @Id), and a property registered through
        // registerRowKeyProperty takes precedence. The mapper's own ID is only the fallback for a class with no key.
        private K getRowKey(final T entity, final Method getter) {
            return getter == null ? Beans.getPropValue(entity, rowKeyPropName) : Beans.getPropValue(entity, getter);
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
         *         empty or exceeds 32,767 bytes
         * @throws RuntimeException if reading an entity's row-key property or converting its value to bytes fails
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         */
        public void delete(final Collection<? extends T> entitiesToDelete) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            if (N.isEmpty(entitiesToDelete)) {
                return;
            }

            final List<Delete> deletes = new ArrayList<>(entitiesToDelete.size());
            Class<?> cachedClass = null;
            Method cachedGetter = null;

            for (final T entity : entitiesToDelete) {
                N.checkArgNotNull(entity, cs.entity);

                final Class<?> cls = entity.getClass();

                if (cls != cachedClass) {
                    cachedGetter = getRowKeyGetMethod(cls);
                    cachedClass = cls;
                }

                deletes.add(new Delete(toNonNullRowKeyBytes(getRowKey(entity, cachedGetter))));
            }

            hbaseExecutor.delete(hbaseTableName, tableName, deletes);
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
         *         {@link HBaseExecutor}) or an empty value wrapper such as {@code Optional.empty()} (which
         *         has no byte representation), or its byte representation is empty or exceeds 32,767 bytes
         * @throws RuntimeException if converting a row key to bytes invokes a failing string conversion
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         */
        public void deleteByRowKey(final K rowKey) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            hbaseExecutor.delete(hbaseTableName, tableName, new Delete(toNonNullRowKeyBytes(rowKey)));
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
         *         {@link HBaseExecutor}) or an empty value wrapper such as {@code Optional.empty()} (which has
         *         no byte representation), or its byte representation is empty or exceeds 32,767 bytes
         * @throws RuntimeException if converting a row key to bytes invokes a failing string conversion
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         */
        public void deleteByRowKey(final Collection<? extends K> rowKeys) throws IllegalArgumentException, RuntimeException, UncheckedIOException {
            if (N.isEmpty(rowKeys)) {
                return;
            }

            final List<Delete> deletes = new ArrayList<>(rowKeys.size());

            for (final K rowKey : rowKeys) {
                deletes.add(new Delete(toNonNullRowKeyBytes(rowKey)));
            }

            hbaseExecutor.delete(hbaseTableName, tableName, deletes);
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
         * @throws IllegalArgumentException if {@code anyGet} is {@code null}
         * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
         * @see AnyGet
         */
        public boolean exists(final AnyGet anyGet) throws IllegalArgumentException, UncheckedIOException {
            N.checkArgNotNull(anyGet, cs.anyGet);

            return hbaseExecutor.exists(hbaseTableName, tableName, anyGet.val());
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
         * @throws IllegalArgumentException if {@code anyGets} is {@code null} or contains a {@code null} element
         * @throws UncheckedIOException if acquiring the table or checking row existence fails with an {@link IOException}
         * @see AnyGet
         */
        public List<Boolean> exists(final List<AnyGet> anyGets) throws IllegalArgumentException, UncheckedIOException {
            return hbaseExecutor.exists(hbaseTableName, tableName, AnyGet.toGet(anyGets));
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
         *         if preparing the target entity's row-key metadata finds an unsupported property type or a missing getter or setter
         * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
         * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
         * @see AnyGet
         */
        public T get(final AnyGet anyGet) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            N.checkArgNotNull(anyGet, cs.anyGet);

            return toValue(hbaseExecutor.get(hbaseTableName, tableName, anyGet.val()), targetEntityClass);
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
         *         if preparing the target entity's row-key metadata finds an unsupported property type or a missing getter or setter
         * @throws UncheckedIOException if acquiring the table, fetching rows, or reading result cells fails with an {@link IOException}
         * @throws RuntimeException if converting a cell or row key, creating a target bean, or reading or assigning one of its properties fails
         * @see AnyGet
         */
        public List<T> get(final List<AnyGet> anyGets) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return toList(hbaseExecutor.get(hbaseTableName, tableName, AnyGet.toGet(anyGets)), targetEntityClass);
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
         * @param family the name of the column family to scan
         * @return a lazy stream of entity objects
         * @throws IllegalArgumentException if the encoded family name is null, empty or longer than 127 bytes
         * @see Stream
         */
        public Stream<T> scan(final String family) throws IllegalArgumentException {
            return mapResults(hbaseExecutor.scan(hbaseTableName, tableName, AnyScan.create().addFamily(family).val()), targetEntityClass);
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
         * @param family the name of the column family
         * @param qualifier the column qualifier
         * @return a lazy stream of entity objects
         * @throws IllegalArgumentException if the encoded family name is null, empty or longer than 127 bytes
         * @see Stream
         */
        public Stream<T> scan(final String family, final String qualifier) throws IllegalArgumentException {
            return mapResults(hbaseExecutor.scan(hbaseTableName, tableName, AnyScan.create().addColumn(family, qualifier).val()), targetEntityClass);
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
         * @param family the column family as a byte array
         * @return a lazy stream of entity objects
         * @throws IllegalArgumentException if the encoded family name is null, empty or longer than 127 bytes
         * @see Stream
         */
        public Stream<T> scan(final byte[] family) throws IllegalArgumentException {
            return mapResults(hbaseExecutor.scan(hbaseTableName, tableName, AnyScan.create().addFamily(family).val()), targetEntityClass);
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
         * @param family the column family as a byte array
         * @param qualifier the column qualifier as a byte array
         * @return a lazy stream of entity objects
         * @throws IllegalArgumentException if the encoded family name is null, empty or longer than 127 bytes
         * @see Stream
         */
        public Stream<T> scan(final byte[] family, final byte[] qualifier) throws IllegalArgumentException {
            return mapResults(hbaseExecutor.scan(hbaseTableName, tableName, AnyScan.create().addColumn(family, qualifier).val()), targetEntityClass);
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
            N.checkArgNotNull(anyScan, cs.anyScan);

            return mapResults(hbaseExecutor.scan(hbaseTableName, tableName, anyScan.val()), targetEntityClass);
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
         *         configured maximum KeyValue size
         * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
         * @see AnyPut
         */
        public void put(final AnyPut anyPut) throws IllegalArgumentException, UncheckedIOException {
            N.checkArgNotNull(anyPut, cs.anyPut);

            hbaseExecutor.put(hbaseTableName, tableName, anyPut.val());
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
         *         with no cells or a cell exceeds the configured maximum KeyValue size
         * @throws UncheckedIOException if acquiring the table or writing the supplied mutations fails with an {@link IOException}
         * @see AnyPut
         */
        public void put(final List<AnyPut> anyPuts) throws IllegalArgumentException, UncheckedIOException {
            hbaseExecutor.put(hbaseTableName, tableName, AnyPut.toPut(anyPuts));
        }

        /**
         * Deletes data from HBase on this mapper's table using an AnyDelete operation.
         *
         * <p><b>Usage Examples:</b></p>
         * <pre>{@code
         * // Delete the latest version of one column
         * mapper.delete(AnyDelete.of("user123").addColumn("info", "email"));   // void
         * }</pre>
         *
         * @param anyDelete the AnyDelete operation specifying what to delete; must not be {@code null}
         * @throws IllegalArgumentException if {@code anyDelete} is {@code null}
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         * @see AnyDelete
         */
        public void delete(final AnyDelete anyDelete) throws IllegalArgumentException, UncheckedIOException {
            N.checkArgNotNull(anyDelete, cs.anyDelete);

            hbaseExecutor.delete(hbaseTableName, tableName, anyDelete.val());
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
         * @throws IllegalArgumentException if {@code anyDeletes} is {@code null} or contains a {@code null} element
         * @throws UncheckedIOException if acquiring the table or applying the delete mutations fails with an {@link IOException}
         * @see AnyDelete
         */
        public void delete(final List<AnyDelete> anyDeletes) throws IllegalArgumentException, UncheckedIOException {
            hbaseExecutor.delete(hbaseTableName, tableName, AnyDelete.toDelete(anyDeletes));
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
         * mapper.mutateRow(rm);   // mutations applied atomically
         * }</pre>
         *
         * @param rm the AnyRowMutations containing the mutations to perform; must not be {@code null}
         * @return the values returned by the {@code Increment} and {@code Append} operations in {@code rm}
         *         (see {@link HBaseExecutor#mutateRow(String, RowMutations)})
         * @throws IllegalArgumentException if {@code rm} is {@code null} or contains no mutations
         * @throws UncheckedIOException if acquiring the table or applying the row mutations fails with an {@link IOException}
         * @see AnyRowMutations
         */
        public Result mutateRow(final AnyRowMutations rm) throws IllegalArgumentException, UncheckedIOException {
            N.checkArgNotNull(rm, cs.rm);

            return hbaseExecutor.mutateRow(hbaseTableName, tableName, rm.val());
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
         * @throws IllegalArgumentException if {@code append} is {@code null}; also if HBase rejects a mutation with no cells
         * @throws UncheckedIOException if acquiring the table or appending the cell values fails with an {@link IOException}
         * @see AnyAppend
         */
        public Result append(final AnyAppend append) throws IllegalArgumentException, UncheckedIOException {
            N.checkArgNotNull(append, cs.append);

            return hbaseExecutor.append(hbaseTableName, tableName, append.val());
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
         * @throws IllegalArgumentException if {@code increment} is {@code null}; also if HBase rejects a mutation with no cells
         * @throws UncheckedIOException if acquiring the table or incrementing the cell values fails with an {@link IOException}
         * @see AnyIncrement
         */
        public Result increment(final AnyIncrement increment) throws IllegalArgumentException, UncheckedIOException {
            N.checkArgNotNull(increment, cs.increment);

            return hbaseExecutor.increment(hbaseTableName, tableName, increment.val());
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
         * @param rowKey the row key (converted to bytes)
         * @param family the column family name (encoded as UTF-8)
         * @param qualifier the column qualifier name (encoded as UTF-8)
         * @param amount the amount to add (negative values decrement)
         * @return the value of the column after the increment
         * @throws IllegalArgumentException if the key is an HBase or {@code Any*} operation,
         *         the encoded key is null, empty or longer than 32,767 bytes, or the encoded family name is null,
         *         empty or longer than 127 bytes
         * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}
         * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
         */
        public long incrementColumnValue(final Object rowKey, final String family, final String qualifier, final long amount)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.incrementColumnValue(hbaseTableName, tableName, rowKey, toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier),
                    amount);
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
         * @param rowKey the row key (converted to bytes)
         * @param family the column family name (encoded as UTF-8)
         * @param qualifier the column qualifier name (encoded as UTF-8)
         * @param amount the amount to add (negative values decrement)
         * @param durability the durability level to use for the WAL write; must not be {@code null}
         * @return the value of the column after the increment
         * @throws IllegalArgumentException if the key is an HBase or {@code Any*} operation,
         *         the encoded key is null, empty or longer than 32,767 bytes, the encoded family name is null,
         *         empty or longer than 127 bytes, or {@code durability} is {@code null}
         * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}
         * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
         * @see Durability
         */
        public long incrementColumnValue(final Object rowKey, final String family, final String qualifier, final long amount, final Durability durability)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.incrementColumnValue(hbaseTableName, tableName, rowKey, toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier),
                    amount, durability);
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
         * @param rowKey the row key (converted to bytes)
         * @param family the column family bytes (used as-is)
         * @param qualifier the column qualifier bytes (used as-is)
         * @param amount the amount to add (negative values decrement)
         * @return the value of the column after the increment
         * @throws IllegalArgumentException if the key is an HBase or {@code Any*} operation,
         *         the encoded key is null, empty or longer than 32,767 bytes, or the encoded family name is null,
         *         empty or longer than 127 bytes
         * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}
         * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
         */
        public long incrementColumnValue(final Object rowKey, final byte[] family, final byte[] qualifier, final long amount)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.incrementColumnValue(hbaseTableName, tableName, rowKey, family, qualifier, amount);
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
         * @param rowKey the row key (converted to bytes)
         * @param family the column family bytes (used as-is)
         * @param qualifier the column qualifier bytes (used as-is)
         * @param amount the amount to add (negative values decrement)
         * @param durability the durability level to use for the WAL write; must not be {@code null}
         * @return the value of the column after the increment
         * @throws IllegalArgumentException if the key is an HBase or {@code Any*} operation,
         *         the encoded key is null, empty or longer than 32,767 bytes, the encoded family name is null,
         *         empty or longer than 127 bytes, or {@code durability} is {@code null}
         * @throws UncheckedIOException if acquiring the table or incrementing the column fails with an {@link IOException}
         * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
         * @see Durability
         */
        public long incrementColumnValue(final Object rowKey, final byte[] family, final byte[] qualifier, final long amount, final Durability durability)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.incrementColumnValue(hbaseTableName, tableName, rowKey, family, qualifier, amount, durability);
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
         * @param rowKey the row key identifying the target region (converted to bytes); must not be {@code null}
         * @return a CoprocessorRpcChannel pointed at the region hosting {@code rowKey}
         * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an empty value wrapper (no byte representation), an HBase
         *         operation or {@code Any*} wrapper
         * @throws UncheckedIOException if acquiring the table fails with an {@link IOException}
         * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
         * @see CoprocessorRpcChannel
         */
        public CoprocessorRpcChannel coprocessorService(final Object rowKey) throws IllegalArgumentException, UncheckedIOException, RuntimeException {
            return hbaseExecutor.coprocessorService(hbaseTableName, tableName, rowKey);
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
         * @param service the service interface class; must not be {@code null}
         * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
         * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
         * @param callable the callable to execute on each region; must not be {@code null}
         * @return a map from region name bytes to the result returned by {@code callable} for that region
         * @throws IllegalArgumentException if {@code service} or {@code callable} is {@code null}, or {@code startRowKey} or {@code endRowKey} is an
         *         HBase operation or {@code Any*} wrapper, or if the bytes of {@code startRowKey} sort after those of a nonempty
         *         {@code endRowKey} (keys are compared as bytes, so the number {@code 9} sorts after {@code 10})
         * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
         * @throws RuntimeException if converting a row-range boundary to bytes fails, or the coprocessor invocation throws a
         *         {@code RuntimeException} (propagated unchanged) or a checked exception other than {@link IOException} (wrapped)
         * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
         * @see Service
         * @see Batch.Call
         */
        public <S extends Service, R> Map<byte[], R> coprocessorService(final Class<S> service, final Object startRowKey, final Object endRowKey,
                final Batch.Call<S, R> callable) throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
            return hbaseExecutor.coprocessorService(hbaseTableName, tableName, service, startRowKey, endRowKey, callable);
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
         * @param service the service interface class; must not be {@code null}
         * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
         * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
         * @param callable the callable to execute on each region; must not be {@code null}
         * @param callback the callback to receive results from each region; must not be {@code null}
         * @throws IllegalArgumentException if {@code service}, {@code callable} or {@code callback} is {@code null}, or {@code startRowKey} or
         *         {@code endRowKey} is an HBase operation or {@code Any*} wrapper, or if the bytes of {@code startRowKey} sort after those of a
         *         nonempty {@code endRowKey} (keys are compared as bytes, so the number {@code 9} sorts after {@code 10})
         * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
         * @throws RuntimeException if converting a row-range boundary to bytes fails, or the coprocessor invocation throws a
         *         {@code RuntimeException} (propagated unchanged) or a checked exception other than {@link IOException} (wrapped)
         * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
         * @see Service
         * @see Batch.Call
         * @see Batch.Callback
         */
        public <S extends Service, R> void coprocessorService(final Class<S> service, final Object startRowKey, final Object endRowKey,
                final Batch.Call<S, R> callable, final Batch.Callback<R> callback)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
            hbaseExecutor.coprocessorService(hbaseTableName, tableName, service, startRowKey, endRowKey, callable, callback);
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
         * @param methodDescriptor the Protocol Buffers method descriptor; must not be {@code null}
         * @param request the Protocol Buffers request message; must not be {@code null}
         * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
         * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
         * @param responsePrototype the prototype for the response message; must not be {@code null}
         * @return a map of region names to their corresponding response messages
         * @throws IllegalArgumentException if {@code methodDescriptor}, {@code request} or {@code responsePrototype} is {@code null}, or
         *         {@code startRowKey} or {@code endRowKey} is an HBase operation or {@code Any*} wrapper, or if the bytes of {@code startRowKey}
         *         sort after those of a nonempty {@code endRowKey} (keys are compared as bytes, so the number {@code 9} sorts after {@code 10})
         * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
         * @throws RuntimeException if converting a row-range boundary to bytes fails, or the coprocessor invocation throws a
         *         {@code RuntimeException} (propagated unchanged) or a checked exception other than {@link IOException} (wrapped)
         * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
         * @see Message
         * @see Descriptors.MethodDescriptor
         */
        public <R extends Message> Map<byte[], R> batchCoprocessorService(final Descriptors.MethodDescriptor methodDescriptor, final Message request,
                final Object startRowKey, final Object endRowKey, final R responsePrototype)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
            return hbaseExecutor.batchCoprocessorService(hbaseTableName, tableName, methodDescriptor, request, startRowKey, endRowKey, responsePrototype);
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
         * @param methodDescriptor the Protocol Buffers method descriptor; must not be {@code null}
         * @param request the Protocol Buffers request message; must not be {@code null}
         * @param startRowKey the start row key (inclusive; {@code null} for unbounded start)
         * @param endRowKey the end row key (inclusive; {@code null} for unbounded end)
         * @param responsePrototype the prototype for the response message; must not be {@code null}
         * @param callback the callback to receive response messages from each region; must not be {@code null}
         * @throws IllegalArgumentException if {@code methodDescriptor}, {@code request}, {@code responsePrototype} or {@code callback} is {@code null},
         *         or {@code startRowKey} or {@code endRowKey} is an HBase operation or {@code Any*} wrapper, or if the bytes of {@code startRowKey}
         *         sort after those of a nonempty {@code endRowKey} (keys are compared as bytes, so the number {@code 9} sorts after {@code 10})
         * @throws UncheckedIOException if acquiring the table or invoking the coprocessor fails with an {@link IOException}
         * @throws RuntimeException if converting a row-range boundary to bytes fails, or the coprocessor invocation throws a
         *         {@code RuntimeException} (propagated unchanged) or a checked exception other than {@link IOException} (wrapped)
         * @throws Error if converting a row-range boundary or invoking the coprocessor throws an {@link Error}, which is propagated unchanged
         * @see Message
         * @see Descriptors.MethodDescriptor
         * @see Batch.Callback
         */
        public <R extends Message> void batchCoprocessorService(final Descriptors.MethodDescriptor methodDescriptor, final Message request,
                final Object startRowKey, final Object endRowKey, final R responsePrototype, final Batch.Callback<R> callback)
                throws IllegalArgumentException, UncheckedIOException, RuntimeException, Error {
            hbaseExecutor.batchCoprocessorService(hbaseTableName, tableName, methodDescriptor, request, startRowKey, endRowKey, responsePrototype, callback);
        }
    }
}
