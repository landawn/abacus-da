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

import static com.landawn.abacus.da.hbase.HBaseExecutor.toFamilyQualifierBytes;
import static com.landawn.abacus.da.hbase.HBaseExecutor.toNonNullRowKeyBytes;
import static com.landawn.abacus.da.hbase.HBaseExecutor.toRowKeyBytes;
import static com.landawn.abacus.da.hbase.HBaseExecutor.toValueBytes;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.UUID;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Operation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.CellVisibility;

import com.landawn.abacus.annotation.SuppressFBWarnings;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.type.Type;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ClassUtil;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Tuple.Tuple3;

/**
 * A fluent builder wrapper around HBase {@link Put} that simplifies data insertion and updates by
 * providing automatic type conversion and object-relational mapping. This class hides the manual
 * byte-array conversions of the native {@link Put} API and offers both programmatic and
 * entity-based construction.
 *
 * <h2>Cell-write semantics and versioning</h2>
 * <p>HBase stores each cell as a {@code (row, family, qualifier, timestamp)} tuple. The
 * {@code addColumn}/{@code add} methods on this class append cells to the underlying Put:</p>
 * <ul>
 *   <li>Every call queues another cell, including calls with the same
 *       {@code (row, family, qualifier, timestamp)}. Such duplicates remain visible through
 *       {@link #size()} and {@link #get(String, String)} until the Put is sent.</li>
 *   <li>When two cells share the same key but differ in timestamp, both versions are stored
 *       (subject to the column family's {@code VERSIONS} setting, which controls how many
 *       historical versions HBase retains).</li>
 *   <li>{@code addColumn(family, qualifier, value)} variants without an explicit timestamp use the
 *       Put's default timestamp at the time of the call — the timestamp supplied at construction or
 *       last set via {@link #setTimestamp(long)}, or the server's current time when none was
 *       supplied. Do not queue the same cell coordinate more than once and rely
 *       on duplicate-resolution order; use distinct timestamps when multiple versions are intended.</li>
 * </ul>
 * <p>In short, repeated {@code addColumn} calls do <i>not</i> concatenate or merge values; for
 * append-style semantics use {@link AnyAppend}, and for atomic counter increments use
 * {@link AnyIncrement}.</p>
 *
 * <p>AnyPut supports multiple construction patterns:
 * <ul>
 * <li><strong>Programmatic Construction</strong>: Manual column-by-column specification</li>
 * <li><strong>Entity Mapping</strong>: Automatic conversion from Java objects using annotations</li>
 * <li><strong>Batch Operations</strong>: Efficient handling of multiple entities</li>
 * <li><strong>Versioning</strong>: Support for timestamped data insertion</li>
 * <li><strong>Column Family Mapping</strong>: Flexible column family and qualifier assignment</li>
 * </ul>
 *
 * <h2>Usage Examples</h2>
 *
 * <h3>Programmatic Construction</h3>
 * <pre>{@code
 * // Basic column insertion
 * AnyPut put = AnyPut.of("user123")
 *                    .addColumn("info", "name", "John Doe")
 *                    .addColumn("info", "email", "john@example.com")
 *                    .addColumn("prefs", "theme", "dark");
 *
 * // Timestamped data insertion
 * long timestamp = System.currentTimeMillis();
 * AnyPut timestampedPut = AnyPut.of("user123", timestamp)
 *                               .addColumn("info", "name", timestamp, "John Doe")
 *                               .addColumn("activity", "lastLogin", timestamp, new Date());
 * }</pre>
 *
 * <h3>Entity Mapping</h3>
 * <pre>{@code
 * @ColumnFamily("info")
 * public class User {
 *     @Id
 *     private String userId;
 *     private String name;
 *     private String email;
 *
 *     public User(String userId, String name, String email) {
 *         this.userId = userId;
 *         this.name = name;
 *         this.email = email;
 *     }
 *
 *     // JavaBean getters and setters for all three properties
 * }
 * }</pre>
 *
 * <p>Map and batch that entity:</p>
 * <pre>{@code
 * User user = new User("user123", "John Doe", "john@example.com");
 * AnyPut entityPut = AnyPut.create(user);
 *
 * // Batch entity insertion
 * List<User> users = List.of(user);
 * List<AnyPut> batchPuts = AnyPut.create(users);
 * }</pre>
 *
 * <h3>Selective Property Mapping</h3>
 * <pre>{@code
 * // Only insert specific properties
 * Set<String> selectedProps = Set.of("name", "email");
 * AnyPut selectivePut = AnyPut.create(user, selectedProps);
 *
 * // Custom naming policy
 * AnyPut snakeCasePut = AnyPut.create(user, NamingPolicy.SNAKE_CASE);
 * }</pre>
 *
 * <h3>Key Features:</h3>
 * <ul>
 * <li><strong>Type Safety</strong>: Automatic conversion of Java objects to HBase byte arrays</li>
 * <li><strong>Entity Mapping</strong>: Object-relational mapping with {@code @ColumnFamily} and {@code @Id} annotations</li>
 * <li><strong>Flexible Construction</strong>: Multiple factory methods for different use cases</li>
 * <li><strong>Batch Support</strong>: Efficient processing of collections of entities</li>
 * <li><strong>Versioning Control</strong>: Support for timestamped data with version management</li>
 * <li><strong>Naming Policies</strong>: Configurable property-to-column name mapping strategies</li>
 * </ul>
 *
 * <h3>Entity Mapping Rules:</h3>
 * <ul>
 * <li><strong>Row Key</strong>: The single {@code @Id}/{@code @ReadOnlyId}-annotated property (or, when no property is annotated,
 *     a property named {@code id} of type {@code int}/{@code Integer}, {@code long}/{@code Long}, {@code String},
 *     {@code java.sql.Timestamp} or {@code UUID}; or the property registered via the deprecated
 *     {@link HBaseExecutor#registerRowKeyProperty(Class, String)}) becomes the row key; it is not written as a column.</li>
 * <li><strong>Written properties</strong>: every other property in the bean's property list is written, including getter-only
 *     properties (computed or field-backed) and properties marked {@code @Transient} or {@code @NonColumn} — these markers are not
 *     consulted here. A getter without a setter is in that list only when the bean class is annotated with {@code @Entity} or the
 *     getter is declared by an {@code @Entity} superclass, on a record, or, when a field backs it, on an immutable or builder-built
 *     class; on an ordinary mutable class it is not a property, so it is not written. Use {@link #create(Object, Collection)} to
 *     restrict the written properties.</li>
 * <li><strong>Column Families</strong>: Resolved from {@link ColumnFamily} annotations on the
 *     individual property or the class; otherwise the property name, converted by the naming policy, is used.</li>
 * <li><strong>Column Qualifiers</strong>: A {@code @Column} name, or the naming-policy-converted property
 *     name when a {@link ColumnFamily} applies; a property that maps to its own family (no
 *     {@code @ColumnFamily} and no {@code @Column}) is stored under the empty qualifier. For nested bean
 *     properties, the bean's own property names become qualifiers under the enclosing property's family;
 *     a nested bean property that carries {@code @Column} is instead stored as a single cell holding the
 *     bean's JSON text.</li>
 * <li><strong>Versioning</strong>: {@link HBaseColumn} property values are stored at their
 *     embedded {@code version()} timestamp.</li>
 * <li><strong>Collections / Maps</strong>: {@code Collection<HBaseColumn>} and
 *     {@code Map<K, HBaseColumn>} properties are expanded into one cell per element, each at
 *     its own version, enabling multi-version storage. The keys of such a map are not written: each value is written at its
 *     own {@code version()}, whatever key it is held under; reading the row back puts each version under a key the declared
 *     key type makes of it (see {@link HBaseExecutor}, "Versioned properties"). So that every row written reads back, a map
 *     value to be written whose version the key type cannot hold (a version outside the range of an {@code Integer} key, any
 *     version under an unsupported key type such as {@code Boolean}, or a version left to the server under an
 *     {@code Integer}, {@code Short}, {@code Byte} or {@code Float} key) is rejected with {@link IllegalArgumentException}
 *     before anything is written.</li>
 * <li><strong>Generic nested beans</strong>: a nested bean's properties are typed with the type arguments its property
 *     declares (when they are all concrete, as {@link HBaseExecutor#toEntity(org.apache.hadoop.hbase.client.Result, Class)}
 *     reads them), so the {@code T value} of a {@code Box<HBaseColumn<String>>} property is a versioned column too.</li>
 * <li><strong>Null values</strong>: Properties whose value is {@code null}, or an empty value wrapper (an empty {@code Optional}
 *     or primitive {@code OptionalXxx}, a {@code Nullable} that is empty or holds {@code null}, a {@code Holder} holding {@code null}),
 *     are skipped, so no cell is written for them; an empty cell would read back as a present empty string for a {@code String}
 *     element. So is a present wrapper that holds such an empty one, possibly through further wrappers
 *     ({@code Optional.of(Optional.empty())}, {@code Optional.of(Holder.of(null))}, {@code Nullable.of(Optional.empty())}), unless
 *     the empty cell it converts to reads back as that very value (or with an equally empty innermost wrapper:
 *     {@code Nullable.empty()} and {@code Nullable.of(null)} count as the same, so {@code Optional.of(Nullable.empty())} of an
 *     {@code Optional<Nullable<byte[]>>} property is written and reads back as {@code Optional.of(Nullable.of(null))}), which it
 *     does when the empty wrapper is the innermost one and
 *     the property's element type reads an empty cell as no value: {@code Optional.of(Optional.empty())} of an
 *     {@code Optional<Optional<byte[]>>} or {@code Optional<Optional<Integer>>} property is written as an empty cell, of an
 *     {@code Optional<Optional<String>>}, {@code Optional<Optional<ByteBuffer>>} or {@code Optional<Optional<Optional<byte[]>>>}
 *     property it is skipped. Likewise an {@link HBaseColumn} (alone or in a versioned collection or map) whose value is such an
 *     empty wrapper, or a present one that rule skips, writes no cell; one whose value is {@code null} is written as an empty
 *     cell. An entity that writes no cell at all (every
 *     non-key property skipped, or an empty {@code selectPropNames}) yields an {@code AnyPut} without cells, which HBase rejects as an
 *     empty put ({@link IllegalArgumentException}) when it is sent.</li>
 * <li><strong>Operations are not entities</strong>: the single-entity {@code create} methods reject an HBase operation (an
 *     {@link org.apache.hadoop.hbase.client.Operation} or {@link org.apache.hadoop.hbase.client.Row}, such as a {@link Put} or
 *     {@code Get}) and every {@code Any*} wrapper ({@code AnyPut}, {@code AnyDelete}, ...) with an {@link IllegalArgumentException};
 *     pass a {@code Put} or {@code AnyPut} directly instead (for example to {@link #of(Put)} or {@link HBaseExecutor#put(String, Put)}).
 *     The collection factories and {@link #toPut(Collection)} pass a {@code Put} or {@code AnyPut} element through unchanged and
 *     reject any other operation element.</li>
 * <li><strong>Maps are not entities</strong>: a {@link Map}, including an {@code @Entity}-annotated {@code Map} subclass, is
 *     rejected with an {@link IllegalArgumentException} (its entries are not mapped to columns); add its entries with
 *     {@link #addColumn(String, String, Object)} instead.</li>
 * </ul>
 *
 * <h3>Performance Considerations:</h3>
 * <ul>
 * <li><strong>Batch Operations</strong>: Use {@code create(Collection)} for multiple entities</li>
 * <li><strong>Selective Mapping</strong>: Specify only needed properties to reduce data transfer</li>
 * <li><strong>Byte Array Allocation</strong>: Family/qualifier strings are freshly encoded to bytes on every call — never
 *     pooled or interned, because HBase operations retain the arrays and expose them through live maps</li>
 * <li><strong>Entity Validation</strong>: Entity structure is validated when {@code create} is first called for a class</li>
 * </ul>
 *
 * @see Put
 * @see AnyDelete
 * @see AnyAppend
 * @see AnyIncrement
 * @see ColumnFamily
 * @see HBaseExecutor
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API Documentation</a>
 */
public final class AnyPut extends AnyMutation<AnyPut> {

    /**
     * Package-private constructor backing {@link #of(Object)}.
     *
     * @param rowKey the row key, converted to bytes via {@link HBaseExecutor#toRowKeyBytes(Object)}
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyPut(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        super(new Put(toNonNullRowKeyBytes(rowKey)));
    }

    /**
     * Package-private constructor backing {@link #of(Object, long)}.
     *
     * @param rowKey the row key, converted to bytes
     * @param timestamp the default timestamp for columns added without an explicit timestamp
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes, or {@code timestamp} is negative
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyPut(final Object rowKey, final long timestamp) throws IllegalArgumentException, RuntimeException {
        super(new Put(toNonNullRowKeyBytes(rowKey), timestamp));
    }

    /**
     * Package-private constructor backing {@link #of(Object, int, int)}.
     *
     * @param rowKey the row key whose byte representation is sliced
     * @param rowOffset the starting offset (0-based) within the row key bytes
     * @param rowLength the number of bytes to use from the row key starting at offset
     * @throws IllegalArgumentException if {@code rowKey} converts to {@code null} or is an HBase operation or {@code Any*}
     *         wrapper (bare or held by a present value wrapper), or {@code rowLength} is zero or exceeds 32,767 bytes
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the converted row bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyPut(final Object rowKey, final int rowOffset, final int rowLength)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException, RuntimeException {
        super(createSlicedPut(rowKey, rowOffset, rowLength));
    }

    // A valid slice of a ByteBuffer row key copies only rowLength bytes (see slicedByteBufferRowOrNull); otherwise the row key
    // is converted with toRowKeyBytes and that copy is sliced.
    private static Put createSlicedPut(final Object rowKey, final int rowOffset, final int rowLength) {
        final byte[] slice = slicedByteBufferRowOrNull(rowKey, rowOffset, rowLength);

        return slice != null ? new Put(slice, 0, rowLength) : new Put(toRowKeyBytes(rowKey), rowOffset, rowLength);
    }

    private static Put createSlicedPut(final Object rowKey, final int rowOffset, final int rowLength, final long timestamp) {
        final byte[] slice = slicedByteBufferRowOrNull(rowKey, rowOffset, rowLength);

        return slice != null ? new Put(slice, 0, rowLength, timestamp) : new Put(toRowKeyBytes(rowKey), rowOffset, rowLength, timestamp);
    }

    /**
     * Package-private constructor backing {@link #of(Object, int, int, long)}.
     *
     * @param rowKey the row key whose byte representation is sliced
     * @param rowOffset the starting offset (0-based) within the row key bytes
     * @param rowLength the number of bytes to use from the row key starting at offset
     * @param timestamp the default timestamp for columns added without an explicit timestamp
     * @throws IllegalArgumentException if {@code rowKey} converts to {@code null} or is an HBase operation or {@code Any*}
     *         wrapper (bare or held by a present value wrapper), {@code rowLength} is zero or exceeds 32,767 bytes, or
     *         {@code timestamp} is negative
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the converted row bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyPut(final Object rowKey, final int rowOffset, final int rowLength, final long timestamp)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException, RuntimeException {
        super(createSlicedPut(rowKey, rowOffset, rowLength, timestamp));
    }

    /**
     * Package-private constructor backing {@link #of(Object, boolean)}.
     *
     * @param rowKey the row key, converted to bytes
     * @param rowIsImmutable when true, the row key byte array is treated as immutable and not defensively copied
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyPut(final Object rowKey, final boolean rowIsImmutable) throws IllegalArgumentException, RuntimeException {
        super(new Put(toRowKeyBytes(rowKey), rowIsImmutable));
    }

    /**
     * Package-private constructor backing {@link #of(Object, long, boolean)}.
     *
     * @param rowKey the row key, converted to bytes
     * @param timestamp the default timestamp for columns added without an explicit timestamp
     * @param rowIsImmutable when true, the row key byte array is treated as immutable and not defensively copied
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes, or {@code timestamp} is negative
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyPut(final Object rowKey, final long timestamp, final boolean rowIsImmutable) throws IllegalArgumentException, RuntimeException {
        super(new Put(toRowKeyBytes(rowKey), timestamp, rowIsImmutable));
    }

    /**
     * Package-private constructor backing {@link #of(ByteBuffer)}.
     *
     * @param rowKey the row key as a ByteBuffer; remaining bytes are copied and its position is
     *               advanced to the limit
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, or its byte representation is empty or exceeds 32,767 bytes
     */
    AnyPut(final ByteBuffer rowKey) throws IllegalArgumentException {
        super(new Put(rowKey));
    }

    /**
     * Package-private constructor backing {@link #of(ByteBuffer, long)}.
     *
     * @param rowKey the row key as a ByteBuffer; remaining bytes are copied and its position is
     *               advanced to the limit
     * @param timestamp the default timestamp for columns added without an explicit timestamp
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, or its byte representation is empty or exceeds 32,767 bytes, or
     *         {@code timestamp} is negative
     */
    AnyPut(final ByteBuffer rowKey, final long timestamp) throws IllegalArgumentException {
        super(new Put(rowKey, timestamp));
    }

    /**
     * Package-private constructor backing {@link #of(Put)}. Copies the given Put's row, timestamp,
     * attributes, priority, and family-to-cells map structure (new collections; the {@code Cell}
     * instances themselves are shared with the source). The
     * {@link org.apache.hadoop.hbase.client.Durability Durability} is <em>not</em> copied: HBase's
     * copy constructor leaves it at {@code Durability.USE_DEFAULT}.
     *
     * @param putToCopy the existing HBase Put to copy
     * @throws IllegalArgumentException if {@code putToCopy} is {@code null}
     * @throws NullPointerException if {@code putToCopy}'s family cell map is {@code null} (see {@code Mutation.setFamilyCellMap}) or
     *         contains a null cell list, or it carries an attribute with a {@code null} name
     */
    AnyPut(final Put putToCopy) throws IllegalArgumentException, NullPointerException {
        super(new Put(N.checkArgNotNull(putToCopy, cs.putToCopy)));
    }

    /**
     * Wraps {@code putToWrap} itself, without copying it (unlike {@link #AnyPut(Put)}). Backs the collection factories,
     * which pass a native {@link Put} element through unchanged.
     *
     * @param putToWrap the Put to wrap; must not be {@code null}
     * @param wrapOnly unused marker that tells this constructor apart from the copying one
     */
    private AnyPut(final Put putToWrap, @SuppressWarnings("unused") final Void wrapOnly) {
        super(putToWrap);
    }

    private Put put() {
        return (Put) op;
    }

    // A put queues whole cells, so has(family, qualifier, [ts,] value) looks for the value in the cell form that
    // addColumn(family, qualifier, [ts,] value) stores (see AnyMutation.toQueuedValueBytes).
    @Override
    byte[] toQueuedValueBytes(final Object value) throws RuntimeException {
        return toValueBytes(value);
    }

    /**
     * Creates a new AnyPut instance for the specified row key.
     *
     * <p>This is the primary factory method for creating put operations. The row key is
     * automatically converted to the appropriate byte array format using HBase's standard
     * conversion mechanisms. Use this variant for most common put operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut put = AnyPut.of("user123")
     *                    .addColumn("info", "name", "John Doe")
     *                    .addColumn("info", "email", "john@example.com");
     * byte[] row = put.getRow();          // bytes of "user123"
     *
     * // A non-String key is converted via its string form:
     * AnyPut numericKey = AnyPut.of(12345);   // row key = bytes of "12345"
     *
     * // Edge: a null row key is rejected.
     * AnyPut.of((Object) null);           // throws IllegalArgumentException
     *
     * // Edge: an empty byte[] row key is rejected (row length is 0).
     * AnyPut.of(new byte[0]);             // throws IllegalArgumentException
     *
     * // Edge: an empty value wrapper converts to no bytes and is rejected like null.
     * AnyPut.of(Optional.empty());        // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key for the put operation, automatically converted to bytes (String, Long, byte[], etc.); must not be {@code null}
     * @return a new AnyPut instance configured for the specified row
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (not a row-key value), or an empty value wrapper (such as an empty {@code Optional}, which
     *         converts to no bytes), or its byte representation is empty or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object, long)
     * @see #of(ByteBuffer)
     */
    public static AnyPut of(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        return new AnyPut(rowKey);
    }

    /**
     * Creates a new AnyPut for the specified row key with a default timestamp applied to every
     * cell that does not carry its own.
     *
     * <p>The {@code timestamp} becomes the Put's default cell timestamp: any
     * {@code addColumn(family, qualifier, value)} call that does not specify a timestamp uses
     * {@code timestamp}; calls that pass an explicit {@code ts} override it on a per-cell basis.
     * Use this when you need to insert data with a specific point-in-time version, such as
     * backdating data or implementing temporal-database patterns.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long eventTime = 1609459200000L;  // Specific timestamp
     * AnyPut timestampedPut = AnyPut.of("user123", eventTime)
     *                               .addColumn("events", "action", "login")
     *                               .addColumn("events", "location", "NYC");
     * long ts = timestampedPut.getTimestamp();   // 1609459200000L
     *
     * // Edge: a negative timestamp is rejected.
     * AnyPut.of("user123", -1L);   // throws IllegalArgumentException
     *
     * // Edge: a null row key is rejected.
     * AnyPut.of((Object) null, eventTime);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key for the put operation, automatically converted to bytes; must not
     *               be {@code null}
     * @param timestamp the default timestamp for cells added without an explicit timestamp
     *                  (milliseconds since epoch)
     * @return a new AnyPut configured with the specified default timestamp
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes, or {@code timestamp} is negative
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object)
     * @see #addColumn(String, String, long, Object)
     */
    public static AnyPut of(final Object rowKey, final long timestamp) throws IllegalArgumentException, RuntimeException {
        return new AnyPut(rowKey, timestamp);
    }

    /**
     * Creates a new AnyPut instance using a subset of the row key object's byte representation.
     *
     * <p>This factory method enables put operations on composite or structured row keys where only
     * a portion of the serialized row key should be used as the actual HBase row key. This is
     * particularly useful for prefix-based row key schemes, fixed-width key formats, or when working
     * with complex key structures that embed multiple identifiers.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Use first 10 bytes of a composite key
     * String compositeKey = "user123456_session789";
     * AnyPut partialKeyPut = AnyPut.of(compositeKey, 0, 10)
     *                              .addColumn("data", "value", "sample");
     * byte[] row = partialKeyPut.getRow();   // bytes of "user123456"
     *
     * // Edge: a negative offset (or out-of-range offset/length) overruns the
     * // converted byte array and is reported by the underlying array copy.
     * AnyPut.of("abc", -1, 2);   // throws ArrayIndexOutOfBoundsException
     * }</pre>
     *
     * @param rowKey the row key object whose byte representation will be sliced
     * @param rowOffset the starting position (0-based) within the row key bytes
     * @param rowLength the number of bytes to use from the row key, starting at offset
     * @return a new AnyPut instance configured with the partial row key
     * @throws IllegalArgumentException if {@code rowKey} converts to {@code null} or is an HBase operation or {@code Any*}
     *         wrapper (bare or held by a present value wrapper), or {@code rowLength} is zero or exceeds 32,767 bytes
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the converted row bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object)
     * @see #of(Object, int, int, long)
     */
    public static AnyPut of(final Object rowKey, final int rowOffset, final int rowLength)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException, RuntimeException {
        return new AnyPut(rowKey, rowOffset, rowLength);
    }

    /**
     * Creates a new AnyPut using a subset of the row key's byte representation, with a default
     * timestamp applied to every cell that does not carry its own.
     *
     * <p>Combines partial row-key extraction (see {@link #of(Object, int, int)}) with the
     * default-timestamp behaviour described in {@link #of(Object, long)}, providing precise put
     * capabilities for complex row-key structures and time-partitioned data.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * String compositeKey = "user123456_region_data";
     * long backfillTime = 1609459200000L;
     * AnyPut complexPut = AnyPut.of(compositeKey, 0, 10, backfillTime)
     *                           .addColumn("data", "imported", true);
     * byte[] row = complexPut.getRow();          // bytes of "user123456"
     * long ts = complexPut.getTimestamp();       // 1609459200000L
     *
     * // Edge: a negative offset overruns the converted byte array.
     * AnyPut.of("abc", -1, 2, backfillTime);     // throws ArrayIndexOutOfBoundsException
     *
     * // Edge: a negative timestamp is rejected.
     * AnyPut.of("abc", 0, 3, -1L);               // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key object whose byte representation will be sliced
     * @param rowOffset the starting position (0-based) within the row key bytes
     * @param rowLength the number of bytes to use from the row key, starting at offset
     * @param timestamp the default timestamp for cells added without an explicit timestamp
     *                  (milliseconds since epoch)
     * @return a new AnyPut configured with the partial row key and default timestamp
     * @throws IllegalArgumentException if {@code rowKey} converts to {@code null} or is an HBase operation or {@code Any*}
     *         wrapper (bare or held by a present value wrapper), {@code rowLength} is zero or exceeds 32,767 bytes, or
     *         {@code timestamp} is negative
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the converted row bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object, int, int)
     * @see #of(Object, long)
     */
    public static AnyPut of(final Object rowKey, final int rowOffset, final int rowLength, final long timestamp)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException, RuntimeException {
        return new AnyPut(rowKey, rowOffset, rowLength, timestamp);
    }

    /**
     * Creates a new AnyPut instance with row immutability flag control.
     *
     * <p>This factory method allows you to specify whether the row key byte array is immutable,
     * which can enable performance optimizations in HBase. When {@code rowIsImmutable} is true,
     * HBase can avoid defensive copying of the row key byte array. Use this variant only when
     * you can guarantee the row key byte array will not be modified after the put is created.</p>
     *
     * <p><strong>Performance Consideration:</strong> Only set {@code rowIsImmutable} to true if you
     * are certain the row key bytes will not be modified, otherwise data corruption may occur. The flag
     * only matters for a {@code byte[]} row key, bare or held by a present value wrapper ({@code Optional},
     * {@code u.Optional}, {@code Nullable} or {@code Holder}, also nested), which is passed through without
     * conversion (so the Put then references the caller's array); any other key type is converted to a fresh
     * array that the caller cannot reach.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Safe to mark as immutable since we won't modify the byte array
     * AnyPut immutablePut = AnyPut.of("user123", true)
     *                             .addColumn("info", "status", "active");
     * byte[] row = immutablePut.getRow();   // bytes of "user123"
     *
     * // Edge: a null row key is rejected (the underlying buffer is null).
     * AnyPut.of((Object) null, true);       // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key for the put operation, automatically converted to bytes; must not be {@code null}
     * @param rowIsImmutable true if the row key byte array is guaranteed to be immutable
     * @return a new AnyPut instance with immutability control
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object, long, boolean)
     * @see #of(Object)
     */
    public static AnyPut of(final Object rowKey, final boolean rowIsImmutable) throws IllegalArgumentException, RuntimeException {
        return new AnyPut(rowKey, rowIsImmutable);
    }

    /**
     * Creates a new AnyPut with a default cell timestamp and a row-immutability hint.
     *
     * <p>Combines the default-timestamp behaviour of {@link #of(Object, long)} with the
     * row-key immutability optimisation of {@link #of(Object, boolean)}. Use this when you need
     * a specific default timestamp <i>and</i> can guarantee the row-key bytes won't be modified
     * by the caller after construction.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long importTime = 1609459200000L;
     * AnyPut optimizedPut = AnyPut.of("user123", importTime, true)
     *                             .addColumn("import", "source", "legacy_system");
     * long ts = optimizedPut.getTimestamp();   // 1609459200000L
     *
     * // Edge: a negative timestamp is rejected.
     * AnyPut.of("user123", -1L, true);         // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key for the put operation, automatically converted to bytes
     * @param timestamp the default timestamp for cells added without an explicit timestamp
     *                  (milliseconds since epoch)
     * @param rowIsImmutable {@code true} if the row-key byte array is guaranteed not to be
     *                       modified after this Put is created
     * @return a new AnyPut with timestamp and immutability control
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes, or {@code timestamp} is negative
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object, boolean)
     * @see #of(Object, long)
     */
    public static AnyPut of(final Object rowKey, final long timestamp, final boolean rowIsImmutable) throws IllegalArgumentException, RuntimeException {
        return new AnyPut(rowKey, timestamp, rowIsImmutable);
    }

    /**
     * Creates a new AnyPut instance for the specified ByteBuffer row key.
     *
     * <p>This factory method creates a put operation using a ByteBuffer as the row key, which is
     * useful for NIO-based operations or when the row key is already in ByteBuffer format. The
     * ByteBuffer's current position and limit determine which bytes are copied for the row key.
     * The relative bulk read advances the input buffer's position to its limit; pass
     * {@code rowKey.duplicate()} if the original position must be preserved.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ByteBuffer keyBuffer = ByteBuffer.wrap("user123".getBytes());
     * AnyPut bufferPut = AnyPut.of(keyBuffer)
     *                          .addColumn("data", "value", "sample");
     * byte[] row = bufferPut.getRow();   // bytes of "user123"
     * int position = keyBuffer.position(); // equals keyBuffer.limit()
     *
     * // Edge: a null ByteBuffer is rejected (the row buffer is null).
     * AnyPut.of((ByteBuffer) null);      // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key as a ByteBuffer; must not be {@code null} and must have at least
     *               one remaining byte; its position is advanced to its limit
     * @return a new AnyPut instance configured for the ByteBuffer row key
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, or its byte representation is empty or exceeds 32,767 bytes
     * @see #of(ByteBuffer, long)
     * @see #of(Object)
     */
    public static AnyPut of(final ByteBuffer rowKey) throws IllegalArgumentException {
        return new AnyPut(rowKey);
    }

    /**
     * Creates a new AnyPut instance for the specified ByteBuffer row key with timestamp control.
     *
     * <p>This factory method creates a put operation using a ByteBuffer as the row key with a
     * default timestamp for columns added without an explicit timestamp. The remaining row bytes are copied,
     * including from a direct buffer, and the input buffer's position is advanced to its limit.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ByteBuffer keyBuffer = ByteBuffer.allocateDirect(16);
     * keyBuffer.put("user123".getBytes());
     * keyBuffer.flip();
     * long timestamp = 1609459200000L;
     * AnyPut timestampedBufferPut = AnyPut.of(keyBuffer, timestamp)
     *                                     .addColumn("events", "action", "login");
     * long ts = timestampedBufferPut.getTimestamp();   // 1609459200000L
     * int position = keyBuffer.position();             // equals keyBuffer.limit()
     *
     * // Edge: a null ByteBuffer is rejected (the row buffer is null).
     * AnyPut.of((ByteBuffer) null, timestamp);         // throws IllegalArgumentException
     *
     * // Edge: a negative timestamp is rejected.
     * AnyPut.of(ByteBuffer.wrap("k".getBytes()), -1L); // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key as a ByteBuffer; must not be {@code null} and must have at least
     *               one remaining byte; its position is advanced to its limit
     * @param timestamp the default timestamp for columns added without an explicit timestamp (milliseconds since epoch)
     * @return a new AnyPut instance with ByteBuffer row key and timestamp control
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, or its byte representation is empty or exceeds 32,767 bytes, or
     *         {@code timestamp} is negative
     * @see #of(ByteBuffer)
     * @see #of(Object, long)
     */
    public static AnyPut of(final ByteBuffer rowKey, final long timestamp) throws IllegalArgumentException {
        return new AnyPut(rowKey, timestamp);
    }

    /**
     * Creates a new AnyPut instance by copying an existing HBase Put operation.
     *
     * <p>This factory method copies the provided HBase Put's row, timestamp, attributes (including
     * the TTL, cluster ids, ACL and cell visibility), priority, and family-to-cells map structure
     * (new collections; the {@code Cell} instances themselves are shared with the source). The
     * {@link org.apache.hadoop.hbase.client.Durability Durability} is not copied: HBase's copy
     * constructor leaves it at {@code Durability.USE_DEFAULT}, so re-apply
     * {@link #setDurability(org.apache.hadoop.hbase.client.Durability) setDurability} on the copy
     * when the source used a non-default level. This is useful when you want to add columns to a
     * copy without affecting the original put, or when converting existing HBase Put objects to the
     * AnyPut wrapper for additional functionality.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Put existingPut = new Put(Bytes.toBytes("user123"));
     * existingPut.addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("John"));
     *
     * AnyPut copiedPut = AnyPut.of(existingPut)
     *                          .addColumn("info", "email", "john@example.com");
     * boolean hasEmail = copiedPut.has("info", "email");                                       // true
     * boolean origUnchanged = !existingPut.has(Bytes.toBytes("info"), Bytes.toBytes("email")); // true
     *
     * // Edge: durability is not carried over by the copy
     * existingPut.setDurability(Durability.SKIP_WAL);
     * Durability d = AnyPut.of(existingPut).getDurability();   // Durability.USE_DEFAULT
     *
     * // Edge: a null Put is rejected.
     * AnyPut.of((Put) null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param putToCopy the existing HBase Put object to copy; must not be null
     * @return a new AnyPut instance with independent collection structure; contained
     *         {@link Cell} instances are shared with the specified put
     * @throws IllegalArgumentException if {@code putToCopy} is {@code null}
     * @throws NullPointerException if {@code putToCopy}'s family cell map is {@code null} (see {@code Mutation.setFamilyCellMap}) or
     *         contains a null cell list, or it carries an attribute with a {@code null} name
     * @see Put
     * @see #val()
     */
    public static AnyPut of(final Put putToCopy) throws IllegalArgumentException, NullPointerException {
        return new AnyPut(putToCopy);
    }

    /**
     * Creates a new AnyPut from a Java entity object using the default camelCase naming policy.
     *
     * <p>Performs automatic object-to-HBase mapping by introspecting the entity's properties and
     * converting them to HBase column families and qualifiers. The entity class must have a row-key
     * property — annotated with {@code @Id}/{@code @ReadOnlyId}, a conventionally typed property named
     * {@code id} when nothing is annotated, or registered via
     * {@link HBaseExecutor#registerRowKeyProperty(Class, String)} — whose value becomes the HBase
     * row key. Properties whose value is {@code null} or an empty {@code Optional}/{@code Nullable}/{@code Holder} are
     * skipped, and so, as a rule, is a present one holding an empty one (such as {@code Optional.of(Optional.empty())}; see the
     * class-level "Null values" rule for when its empty cell is written instead). See the class-level "Entity
     * Mapping Rules" section for full details, including how nested beans, {@link HBaseColumn}
     * values, and {@code Collection}/{@code Map} of {@link HBaseColumn} are mapped.</p>
     *
     * <p>An HBase operation is not an entity: a {@link Put} (or any other
     * {@link org.apache.hadoop.hbase.client.Operation} or {@link org.apache.hadoop.hbase.client.Row}) or an {@code Any*} wrapper
     * such as an {@code AnyPut} is rejected; pass the {@code Put} or {@code AnyPut} directly instead. Neither is a {@link Map},
     * even an {@code @Entity}-annotated {@code Map} subclass: it is rejected as not a bean.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * @ColumnFamily("info")
     * public class User {
     *     @Id
     *     private String userId;
     *     private String name;
     *     private String email;
     *
     *     public User(String userId, String name, String email) {
     *         this.userId = userId;
     *         this.name = name;
     *         this.email = email;
     *     }
     *
     *     // getters and setters
     * }
     * }</pre>
     *
     * <p>Map an instance of that entity:</p>
     * <pre>{@code
     * User user = new User("user123", "John Doe", "john@example.com");
     * AnyPut put = AnyPut.create(user);
     * byte[] row = put.getRow();             // bytes of "user123"
     * boolean hasName = put.has("info", "name");   // true
     *
     * // Edge: a null entity is rejected.
     * AnyPut.create((Object) null);          // throws IllegalArgumentException
     *
     * // Edge: an HBase operation is not mapped as a bean; pass it directly instead.
     * AnyPut.create(new Put(Bytes.toBytes("user123")));   // throws IllegalArgumentException
     * AnyPut.create(AnyPut.of("user123"));                // throws IllegalArgumentException
     * }</pre>
     *
     * @param entity the Java object to convert to a put operation; must not be null, must
     *               have a row-key property, and must not be an HBase operation, an {@code Any*} wrapper or a {@code Map}
     * @return a new AnyPut populated from the entity
     * @throws IllegalArgumentException if {@code entity} is {@code null} or an HBase operation ({@code Operation}/{@code Row}) or {@code Any*}
     *         wrapper, an entity to convert is not a bean (a {@code Map} never is) or has missing, multiple or unsupported row-key properties,
     *         its row-key value is null, empty or exceeds 32,767 bytes, a column version is negative or does not fit its versioned map's key type, or an encoded column family exceeds 127
     *         bytes
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value to bytes fails
     * @see #create(Object, NamingPolicy)
     * @see #create(Object, Collection)
     * @see ColumnFamily
     */
    public static AnyPut create(final Object entity) throws IllegalArgumentException, NullPointerException, RuntimeException {
        return create(entity, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Creates a new AnyPut instance from a Java entity object using the specified naming policy.
     *
     * <p>This factory method performs automatic object-to-HBase mapping with custom property name
     * conversion. The naming policy controls how Java property names are converted to HBase column
     * qualifiers — and to column family names where no {@link ColumnFamily} applies — (e.g., SNAKE_CASE
     * converts "userName" to "user_name"); explicit {@code @Column} names are used as-is. This enables flexible
     * integration with different naming conventions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User("user123", "John Doe", "john@example.com");
     * AnyPut snakeCasePut = AnyPut.create(user, NamingPolicy.SNAKE_CASE);
     * // For an entity property named "userName", the qualifier would be "user_name".
     * byte[] row = snakeCasePut.getRow();   // bytes of "user123"
     *
     * // Edge: a null naming policy is rejected.
     * AnyPut.create(user, (NamingPolicy) null);                 // throws IllegalArgumentException
     *
     * // Edge: a null entity is rejected.
     * AnyPut.create((Object) null, NamingPolicy.CAMEL_CASE);    // throws IllegalArgumentException
     *
     * // Edge: an HBase operation or Any* wrapper is not mapped as a bean.
     * AnyPut.create(AnyPut.of("user123"), NamingPolicy.SNAKE_CASE);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param entity the Java object to convert to a put operation; must not be null, and must not be an HBase operation
     *               ({@code Operation}/{@code Row}, such as a {@code Put}) or an {@code Any*} wrapper
     * @param namingPolicy the naming policy for property-to-column name conversion; must not be null
     * @return a new AnyPut instance with data from the entity
     * @throws IllegalArgumentException if {@code entity} or {@code namingPolicy} is {@code null}, {@code entity} is an HBase operation or
     *         {@code Any*} wrapper, an entity to convert is not a bean or has missing, multiple or unsupported row-key properties, its row-key
     *         value is null, empty or exceeds 32,767 bytes, a column version is negative or does not fit its versioned map's key type, or an encoded column family exceeds 127 bytes
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value to bytes fails
     * @see #create(Object)
     * @see NamingPolicy
     */
    public static AnyPut create(final Object entity, final NamingPolicy namingPolicy) throws IllegalArgumentException, NullPointerException, RuntimeException {
        return create(entity, null, namingPolicy);
    }

    /**
     * Creates a list of AnyPut instances from a collection of Java entity objects.
     *
     * <p>This batch factory method converts multiple entities to put operations in a single call,
     * using the default camelCase naming policy. This is more convenient than calling
     * {@code create(Object)} in a loop. Any AnyPut instances in the collection are passed through
     * unchanged, a native {@link Put} element is wrapped (not copied) in a new AnyPut whose {@link #val()} is that Put, and
     * other objects are converted using entity mapping; any other HBase operation or {@code Any*} wrapper element is rejected.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(user1, user2, user3);
     * List<AnyPut> puts = AnyPut.create(users);
     * int count = puts.size();   // 3
     *
     * // A native Put element is passed through: the AnyPut wraps that same Put.
     * Put nativePut = new Put(Bytes.toBytes("user4")).addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("Dan"));
     * boolean same = AnyPut.create(List.of(nativePut)).get(0).val() == nativePut;   // true
     *
     * // Edge: an empty collection yields an empty list.
     * List<AnyPut> none = AnyPut.create(Collections.emptyList());   // size() == 0
     *
     * // Edge: a null collection is rejected.
     * AnyPut.create((Collection<?>) null);   // throws IllegalArgumentException
     *
     * // Edge: an operation other than a Put is not an entity.
     * AnyPut.create(List.of(AnyDelete.of("user1")));   // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the collection of Java objects to convert; must not be null
     * @return a list of AnyPut instances, one for each entity
     * @throws IllegalArgumentException if {@code entities} or one of its elements is {@code null}, an element is an HBase operation
     *         ({@code Operation}/{@code Row}) or {@code Any*} wrapper other than a {@code Put} or {@code AnyPut}, an entity to convert is not a
     *         bean or has missing, multiple or unsupported row-key properties, its row-key value is null, empty or exceeds 32,767 bytes, a
     *         column version is negative, or an encoded column family exceeds 127 bytes
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value to bytes fails
     * @see #create(Collection, NamingPolicy)
     * @see #create(Object)
     */
    public static List<AnyPut> create(final Collection<?> entities) throws IllegalArgumentException, NullPointerException, RuntimeException {
        return create(entities, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Creates a list of AnyPut instances from a collection of entities using the specified naming policy.
     *
     * <p>This batch factory method converts multiple entities to put operations with custom naming
     * policy. Useful for bulk operations where property names need to follow a specific convention
     * like SNAKE_CASE or UPPER_CAMEL_CASE. An {@code AnyPut} element is passed through unchanged, and a native {@link Put}
     * element is wrapped (not copied) in a new AnyPut; the naming policy is not applied to either. Any other HBase operation or
     * {@code Any*} wrapper element is rejected.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = loadUsersFromLegacySystem();
     * List<AnyPut> puts = AnyPut.create(users, NamingPolicy.SNAKE_CASE);
     * int count = puts.size();   // one AnyPut per entity
     *
     * // Edge: a null naming policy is rejected.
     * AnyPut.create(users, (NamingPolicy) null);              // throws IllegalArgumentException
     *
     * // Edge: a null collection is rejected.
     * AnyPut.create((Collection<?>) null, NamingPolicy.SNAKE_CASE);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the collection of Java objects to convert; must not be null
     * @param namingPolicy the naming policy for property-to-column name conversion; must not be null
     * @return a list of AnyPut instances, one for each entity
     * @throws IllegalArgumentException if {@code entities} or one of its elements or {@code namingPolicy} is {@code null}, an element is an
     *         HBase operation ({@code Operation}/{@code Row}) or {@code Any*} wrapper other than a {@code Put} or {@code AnyPut}, an entity to
     *         convert is not a bean or has missing, multiple or unsupported row-key properties, its row-key value is null, empty or exceeds
     *         32,767 bytes, a column version is negative or does not fit its versioned map's key type, or an encoded column family exceeds 127 bytes
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value to bytes fails
     * @see #create(Collection)
     * @see NamingPolicy
     */
    public static List<AnyPut> create(final Collection<?> entities, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, NullPointerException, RuntimeException {
        return create(entities, null, namingPolicy);
    }

    /**
     * Creates a new AnyPut instance from selected properties of a Java entity object.
     *
     * <p>This selective factory method creates a put operation containing only the specified properties
     * from the entity. This is useful when you want to update only certain columns without affecting
     * others, or when implementing partial updates. Uses the default camelCase naming policy.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User("user123", "Alice", "alice@example.com");
     *
     * // Include only the "name" property; "email" is left out
     * AnyPut partialPut = AnyPut.create(user, Arrays.asList("name"));
     * boolean hasName = partialPut.has("info", "name");     // true
     * boolean hasEmail = partialPut.has("info", "email");   // false
     *
     * // Edge: a null selection includes all properties.
     * AnyPut allProps = AnyPut.create(user, (Collection<String>) null);
     * boolean nameAndEmail = allProps.has("info", "email"); // true
     *
     * // Edge: a null entity is rejected.
     * AnyPut.create((Object) null, Arrays.asList("name"));  // throws IllegalArgumentException
     *
     * // Edge: an HBase operation or Any* wrapper is not mapped as a bean.
     * AnyPut.create(AnyPut.of("user123"), Arrays.asList("name"));   // throws IllegalArgumentException
     * }</pre>
     *
     * @param entity the Java object to convert; must not be null, and must not be an HBase operation ({@code Operation}/{@code Row},
     *               such as a {@code Put}) or an {@code Any*} wrapper
     * @param selectPropNames the property names to include in the put; if null, all properties are included
     * @return a new AnyPut instance with only the selected properties
     * @throws IllegalArgumentException if {@code entity} is {@code null} or an HBase operation or {@code Any*} wrapper, an entity to convert is
     *         not a bean or has missing, multiple or unsupported row-key properties, its row-key value is null, empty or exceeds 32,767 bytes, a
     *         selected property does not exist, a column version is negative or does not fit its versioned map's key type, or an encoded column family exceeds 127 bytes
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value to bytes fails
     * @see #create(Object, Collection, NamingPolicy)
     * @see #create(Object)
     */
    public static AnyPut create(final Object entity, final Collection<String> selectPropNames)
            throws IllegalArgumentException, NullPointerException, RuntimeException {
        return create(entity, selectPropNames, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Creates a new AnyPut instance from selected properties of an entity using the specified naming policy.
     *
     * <p>This selective factory method combines property selection with custom naming policy, providing
     * maximum flexibility for partial updates with specific naming conventions. Only the specified
     * properties will be included in the put operation.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * User user = new User("user123", "Alice", "alice@example.com");
     *
     * AnyPut put = AnyPut.create(user, Arrays.asList("name"), NamingPolicy.CAMEL_CASE);
     * boolean hasName = put.has("info", "name");     // true
     * boolean hasEmail = put.has("info", "email");   // false
     *
     * // Edge: a null naming policy is rejected.
     * AnyPut.create(user, Arrays.asList("name"), (NamingPolicy) null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param entity the Java object to convert; must not be null, and must not be an HBase operation ({@code Operation}/{@code Row},
     *               such as a {@code Put}) or an {@code Any*} wrapper
     * @param selectPropNames the property names to include; if null, all properties are included
     * @param namingPolicy the naming policy for property-to-column name conversion; must not be null
     * @return a new AnyPut instance with only the selected properties
     * @throws IllegalArgumentException if {@code entity} or {@code namingPolicy} is {@code null}, {@code entity} is an HBase operation or
     *         {@code Any*} wrapper, an entity to convert is not a bean or has missing, multiple or unsupported row-key properties, its row-key
     *         value is null, empty or exceeds 32,767 bytes, a selected property does not exist, a column version is negative or does not fit its versioned map's key type, or an encoded column
     *         family exceeds 127 bytes
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value to bytes fails
     * @see #create(Object, Collection)
     * @see NamingPolicy
     */
    public static AnyPut create(final Object entity, final Collection<String> selectPropNames, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, NullPointerException, RuntimeException {
        N.checkArgNotNull(entity, cs.entity);
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);
        checkNotOperation(entity);
        checkNotMap(entity);

        final PutEntityMeta meta = resolvePutEntityMeta(entity.getClass(), selectPropNames, namingPolicy);

        return wrap(createPut(entity, namingPolicy, meta));
    }

    /**
     * Creates a list of AnyPut instances from selected properties of multiple entities.
     *
     * <p>This batch selective factory method creates put operations for multiple entities, including
     * only the specified properties from each. This is efficient for partial bulk updates where you
     * want to update the same set of properties across many entities. An {@code AnyPut} element is
     * passed through unchanged, and a native {@link Put} element is wrapped (not copied) in a new AnyPut;
     * {@code selectPropNames} is not applied to either. Any other HBase operation or {@code Any*} wrapper element is rejected.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(new User("u1", "A", "a@x"), new User("u2", "B", "b@x"));
     *
     * List<AnyPut> puts = AnyPut.create(users, Arrays.asList("name"));
     * int count = puts.size();                             // 2
     * boolean hasName = puts.get(0).has("info", "name");   // true
     * boolean hasEmail = puts.get(0).has("info", "email"); // false
     *
     * // Edge: a null collection is rejected.
     * AnyPut.create((Collection<?>) null, Arrays.asList("name"));   // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the collection of Java objects to convert; must not be null
     * @param selectPropNames the property names to include from each entity; if null, all properties are included
     * @return a list of AnyPut instances with only the selected properties from each entity
     * @throws IllegalArgumentException if {@code entities} or one of its elements is {@code null}, an element is an HBase operation
     *         ({@code Operation}/{@code Row}) or {@code Any*} wrapper other than a {@code Put} or {@code AnyPut}, an entity to convert is not a
     *         bean or has missing, multiple or unsupported row-key properties, its row-key value is null, empty or exceeds 32,767 bytes, a
     *         selected property does not exist, a column version is negative or does not fit its versioned map's key type, or an encoded column family exceeds 127 bytes
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value to bytes fails
     * @see #create(Collection, Collection, NamingPolicy)
     * @see #create(Object, Collection)
     */
    public static List<AnyPut> create(final Collection<?> entities, final Collection<String> selectPropNames)
            throws IllegalArgumentException, NullPointerException, RuntimeException {
        return create(entities, selectPropNames, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Creates a list of AnyPut instances from selected properties of multiple entities with custom naming policy.
     *
     * <p>This comprehensive batch factory method combines selective property inclusion, multiple entities,
     * and custom naming policy, providing maximum flexibility for bulk partial updates with specific
     * naming conventions. An {@code AnyPut} element is passed through unchanged, and a native {@link Put} element is wrapped
     * (not copied) in a new AnyPut; neither {@code selectPropNames} nor the naming policy is applied to either. Any other HBase
     * operation or {@code Any*} wrapper element is rejected.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(new User("u1", "A", "a@x"));
     *
     * List<AnyPut> puts = AnyPut.create(users, Arrays.asList("name"), NamingPolicy.CAMEL_CASE);
     * int count = puts.size();   // 1
     *
     * // Edge: a null naming policy is rejected.
     * AnyPut.create(users, Arrays.asList("name"), (NamingPolicy) null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the collection of Java objects to convert; must not be null
     * @param selectPropNames the property names to include from each entity; if null, all properties included
     * @param namingPolicy the naming policy for property-to-column name conversion; must not be null
     * @return a list of AnyPut instances with selected properties from each entity
     * @throws IllegalArgumentException if {@code entities} or one of its elements or {@code namingPolicy} is {@code null}, an element is an
     *         HBase operation ({@code Operation}/{@code Row}) or {@code Any*} wrapper other than a {@code Put} or {@code AnyPut}, an entity to
     *         convert is not a bean or has missing, multiple or unsupported row-key properties, its row-key value is null, empty or exceeds
     *         32,767 bytes, a selected property does not exist, a column version is negative or does not fit its versioned map's key type, or an encoded column family exceeds 127 bytes
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value to bytes fails
     * @see #create(Collection, Collection)
     * @see NamingPolicy
     */
    public static List<AnyPut> create(final Collection<?> entities, final Collection<String> selectPropNames, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, NullPointerException, RuntimeException {
        N.checkArgNotNull(entities, cs.entities);

        for (final Object entity : entities) {
            N.checkArgNotNull(entity, cs.entity);
        }
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);

        final List<AnyPut> anyPuts = new ArrayList<>(entities.size());
        Class<?> cachedClass = null;
        PutEntityMeta cachedMeta = null;

        for (final Object entity : entities) {
            if (entity instanceof AnyPut anyPut) {
                anyPuts.add(anyPut);
            } else if (entity instanceof Put put) {
                anyPuts.add(wrap(put));
            } else {
                checkNotOperation(entity);
                checkNotMap(entity);

                final Class<?> cls = entity.getClass();

                if (cls != cachedClass) {
                    cachedMeta = resolvePutEntityMeta(cls, selectPropNames, namingPolicy);
                    cachedClass = cls;
                }

                anyPuts.add(wrap(createPut(entity, namingPolicy, cachedMeta)));
            }
        }

        return anyPuts;
    }

    // Wraps a native Put element of a collection factory without copying it, as an AnyPut element is passed through.
    private static AnyPut wrap(final Put put) {
        return new AnyPut(put, (Void) null);
    }

    // WHY: an HBase operation (Put, Get, Delete, Increment, Append, Scan, RowMutations...) and every Any* wrapper look like beans
    // to the property introspection, whose row key would be the operation id (getId()/setId()): mapping one failed with a
    // misleading "row key property value is null" error, or, with an operation id set, built a garbage Put whose cells were
    // its durability, familyCellMap, clusterIds, priority... An operation is never an entity, so reject it with a clear message.
    private static void checkNotOperation(final Object entity) throws IllegalArgumentException {
        if (entity instanceof Operation || entity instanceof Row || entity instanceof AnyOperation) {
            throw new IllegalArgumentException("Cannot map " + ClassUtil.getCanonicalClassName(entity.getClass())
                    + " as an entity: AnyPut.create maps the properties of an entity bean, not an HBase operation. Pass the Put or AnyPut directly"
                    + " (for example to AnyPut.of(Put) or HBaseExecutor.put) instead");
        }
    }

    // WHY: Beans.isBeanClass accepts an @Entity-annotated Map subclass, whose bean "properties" are its Map getters: with an id
    // property, such a Map was written as the cells keySet/values/entrySet/size/empty and its entries never became columns. A
    // plain Map is already rejected (ParserUtil.getBeanInfo: "Map implementations are never treated as beans"); reject every
    // Map the same way, before the bean introspection, instead of writing garbage cells.
    private static void checkNotMap(final Object entity) throws IllegalArgumentException {
        if (entity instanceof Map) {
            throw new IllegalArgumentException("Cannot map " + ClassUtil.getCanonicalClassName(entity.getClass())
                    + " as an entity: AnyPut.create maps the properties of an entity bean, and a Map (even an @Entity-annotated Map subclass) is"
                    + " not one. Add its entries as columns instead (for example with AnyPut.of(rowKey).addColumn(family, qualifier, value))");
        }
    }

    // Caches immutable reflection and String column metadata across homogeneous batch elements. It holds no encoded byte[]: HBase
    // keeps the family byte[] passed to Put.addColumn by reference as the key of each Put's live (caller-reachable) familyCellMap,
    // so a cached family array would be one mutable key shared by every Put of the batch. (The qualifier would be safe to share,
    // since the KeyValue copies it into its own backing array, but it is encoded per Put for uniformity.)
    private record PutEntityMeta(Class<?> cls, Map<String, Tuple3<String, String, Boolean>> classFamilyColumnNameMap, Method rowKeyGetMethod,
            boolean annotatedByDefaultColumnFamily, Collection<PropInfo> selectPropInfos) {
    }

    private static PutEntityMeta resolvePutEntityMeta(final Class<?> cls, final Collection<String> selectPropNames, final NamingPolicy namingPolicy)
            throws IllegalArgumentException {
        final BeanInfo entityInfo = ParserUtil.getBeanInfo(cls);
        final Collection<PropInfo> selectPropInfos = selectPropNames == null ? entityInfo.propInfoList : N.map(selectPropNames, propName -> {
            final PropInfo propInfo = entityInfo.getPropInfo(propName);

            if (propInfo == null) {
                throw new IllegalArgumentException(
                        "The specified class: " + ClassUtil.getCanonicalClassName(cls) + " doesn't have the specified property: " + propName);
            }

            return propInfo;
        });

        HBaseExecutor.checkEntityClass(cls);

        final Map<String, Tuple3<String, String, Boolean>> classFamilyColumnNameMap = HBaseExecutor.getClassFamilyColumnNameMap(cls, namingPolicy);
        final Method rowKeySetMethod = HBaseExecutor.getRowKeySetMethod(cls);

        if (rowKeySetMethod == null) {
            throw new IllegalArgumentException(
                    "Row key property is required to create AnyPut instance. But no row key property found in class: " + ClassUtil.getCanonicalClassName(cls));
        }

        final Method rowKeyGetMethod = Beans.getPropGetter(cls, Beans.getPropNameByMethod(rowKeySetMethod));
        final boolean annotatedByDefaultColumnFamily = HBaseExecutor.hasColumnFamilyValue(entityInfo.getAnnotation(ColumnFamily.class));

        return new PutEntityMeta(cls, classFamilyColumnNameMap, rowKeyGetMethod, annotatedByDefaultColumnFamily, selectPropInfos);
    }

    /**
     * Builds a native {@link Put} from pre-resolved entity metadata and the selected readable properties.
     *
     * @param entity the entity to convert
     * @param namingPolicy the policy used to map property names
     * @param meta the resolved entity metadata
     * @return the populated native {@link Put}
     * @throws IllegalArgumentException if the entity's row key is null, empty or too long,
     *         a column timestamp is negative, or an encoded column family or cell exceeds HBase's size limit
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value fails
     */
    // WHY every cell value is converted with its property's declared type (toValueBytes(Object, Type)), taken from the same
    // PropInfo/BeanInfo and the same type-argument path as HBaseExecutor.toEntity reads the cell back with: the reader decodes
    // legacy text only for a property typed as a value wrapper of byte[], so exactly those cells are written escaped (see
    // HBaseExecutor.escapeLegacyByteArrayText) and every other cell raw. A versioned property of a generic nested bean whose
    // value type is such a wrapper is also read for the ONE text cell earlier versions wrote for the whole property, so a
    // version whose array is itself exactly that text is escaped too (see HBaseExecutor.toVersionedValueBytes).
    private static Put createPut(final Object entity, final NamingPolicy namingPolicy, final PutEntityMeta meta)
            throws IllegalArgumentException, NullPointerException, RuntimeException {
        final Object rowKeyValue = Beans.<Object> getPropValue(entity, meta.rowKeyGetMethod);

        if (rowKeyValue == null) {
            throw new IllegalArgumentException(
                    "Row key property is required to create AnyPut instance. But the row key property value is null in the entity of class: "
                            + ClassUtil.getCanonicalClassName(meta.cls));
        }

        final Put put = new Put(toNonNullRowKeyBytes(rowKeyValue));
        final Map<String, Tuple3<String, String, Boolean>> classFamilyColumnNameMap = meta.classFamilyColumnNameMap;
        final Method rowKeyGetMethod = meta.rowKeyGetMethod;
        final boolean annotatedByDefaultColumnFamily = meta.annotatedByDefaultColumnFamily;

        PropInfo columnPropInfo = null;
        Collection<HBaseColumn<?>> columnColl = null;
        // the keys of a versioned map are never read here: each value is written at its own version()
        Map<?, HBaseColumn<?>> columnMap = null;
        HBaseColumn<?> column = null;
        Object propValue = null;
        Tuple3<String, String, Boolean> tp = null;
        String columnName = null;

        for (final PropInfo propInfo : meta.selectPropInfos) {
            // getMethod is null for a public-field property; such a property is never the row key (which requires a getter).
            if (propInfo.getMethod != null && propInfo.getMethod.equals(rowKeyGetMethod)) {
                continue;
            }

            propValue = propInfo.getPropValue(entity);

            // An empty Optional/Nullable/Holder is skipped like null: it has no string form, and the empty cell it would
            // become reads back as a PRESENT empty string for a String element (Optional.of(""), Nullable.of(""), Holder.of("")).
            // So is a present one holding an empty one (Optional.of(Optional.empty())), unless its empty cell reads back as
            // itself (see HBaseExecutor.isSkippedValue).
            if (propValue == null || HBaseExecutor.isSkippedValue(propValue, propInfo.jsonXmlType)) {
                continue;
            }

            tp = classFamilyColumnNameMap.get(propInfo.name);
            columnName = tp._3 || annotatedByDefaultColumnFamily || HBaseExecutor.hasColumnFamilyValue(propInfo.getAnnotation(ColumnFamily.class)) ? tp._2
                    : HBaseExecutor.EMPTY_QUALIFIER; //NOSONAR
            final byte[] familyBytes = toFamilyQualifierBytes(tp._1);

            if (propInfo.jsonXmlType.isBean() && !tp._3) { //NOSONAR
                // The nested bean class is taken from jsonXmlType.javaType(), the same source HBaseExecutor.toEntity reads the
                // cells back with, so both sides always resolve the same family/column metadata. (In abacus-common 8.3.x it equals
                // propInfo.clazz, which is already concrete for a @Type("ConcreteBean")-annotated interface property and for a
                // type-variable property of a parameterized subclass; this is read-side consistency, not a behaviour change.)
                final Class<?> propEntityClass = propInfo.jsonXmlType.javaType();
                final Map<String, Tuple3<String, String, Boolean>> propEntityFamilyColumnNameMap = HBaseExecutor.getClassFamilyColumnNameMap(propEntityClass,
                        namingPolicy);
                // WHY the property's parameterized BeanInfo (the one toEntity reads the cells back with): for a generic nested bean
                // (a Box<T> property declared as Box<HBaseColumn<String>>, or Box<List<HBaseColumn<String>>>) the class's BeanInfo
                // types T as Object, so the HBaseColumn value(s) bound to T were written as ONE text cell ("5:v", a JSON list or
                // map) at the latest timestamp instead of one cell per version at its own timestamp. Other type arguments write
                // the same bytes either way (a value is written by its runtime type), except a wrapper of byte[] bound to T, whose
                // cell is escaped by this declared type (see createPut's note), as the same BeanInfo decodes it on the read side.
                final BeanInfo propBeanInfo = HBaseExecutor.getNestedBeanInfo(propInfo, propEntityClass);
                final Object propEntity = propValue;
                Tuple3<String, String, Boolean> propEntityTP = null;

                // Walk the bean's readable properties (getter or public field), matching the read side in
                // HBaseExecutor.toEntity; iterating getter methods only would silently drop public-field properties.
                for (final PropInfo nestedPropInfo : propBeanInfo.propInfoList) {
                    columnPropInfo = nestedPropInfo;

                    propValue = columnPropInfo.getPropValue(propEntity);

                    // Skipped like null, as at the top level (see the comment there).
                    if (propValue == null || HBaseExecutor.isSkippedValue(propValue, columnPropInfo.jsonXmlType)) {
                        continue;
                    }

                    propEntityTP = propEntityFamilyColumnNameMap.get(columnPropInfo.name);

                    if (columnPropInfo.jsonXmlType.isMap() && columnPropInfo.jsonXmlType.parameterTypes().get(1).javaType().equals(HBaseColumn.class)) {
                        columnMap = (Map<?, HBaseColumn<?>>) propValue;

                        if (!columnMap.isEmpty()) {
                            final byte[] qualifierBytes = toFamilyQualifierBytes(propEntityTP._2);

                            final Type<?> valueType = columnPropInfo.jsonXmlType.parameterTypes().get(1).elementType();
                            final Type<?> legacyTextType = HBaseExecutor.legacyVersionedTextType(propBeanInfo, propEntityClass, columnPropInfo, valueType);

                            for (final HBaseColumn<?> e : columnMap.values()) {
                                addVersionedColumnToPut(put, familyBytes, qualifierBytes, e, valueType, legacyTextType, columnPropInfo);
                            }
                        }
                    } else if (columnPropInfo.jsonXmlType.isCollection()
                            && columnPropInfo.jsonXmlType.parameterTypes().get(0).javaType().equals(HBaseColumn.class)) {
                        columnColl = (Collection<HBaseColumn<?>>) propValue;

                        if (!columnColl.isEmpty()) {
                            final byte[] qualifierBytes = toFamilyQualifierBytes(propEntityTP._2);

                            final Type<?> valueType = columnPropInfo.jsonXmlType.parameterTypes().get(0).elementType();
                            final Type<?> legacyTextType = HBaseExecutor.legacyVersionedTextType(propBeanInfo, propEntityClass, columnPropInfo, valueType);

                            for (final HBaseColumn<?> e : columnColl) {
                                addVersionedColumnToPut(put, familyBytes, qualifierBytes, e, valueType, legacyTextType, null);
                            }
                        }
                    } else if (columnPropInfo.jsonXmlType.javaType().equals(HBaseColumn.class)) {
                        column = (HBaseColumn<?>) propValue;

                        final Type<?> valueType = columnPropInfo.jsonXmlType.parameterTypes().get(0);

                        addVersionedColumnToPut(put, familyBytes, toFamilyQualifierBytes(propEntityTP._2), column, valueType,
                                HBaseExecutor.legacyVersionedTextType(propBeanInfo, propEntityClass, columnPropInfo, valueType), null);
                    } else {
                        addColumnToPut(put, familyBytes, toFamilyQualifierBytes(propEntityTP._2), toValueBytes(propValue, columnPropInfo.jsonXmlType));
                    }
                }
            } else if (propInfo.jsonXmlType.isMap() && propInfo.jsonXmlType.parameterTypes().get(1).javaType().equals(HBaseColumn.class)) {
                columnMap = (Map<?, HBaseColumn<?>>) propValue;

                if (!columnMap.isEmpty()) {
                    final byte[] qualifierBytes = toFamilyQualifierBytes(columnName);

                    final Type<?> valueType = propInfo.jsonXmlType.parameterTypes().get(1).elementType();

                    for (final HBaseColumn<?> e : columnMap.values()) {
                        addVersionedColumnToPut(put, familyBytes, qualifierBytes, e, valueType, null, propInfo);
                    }
                }
            } else if (propInfo.jsonXmlType.isCollection() && propInfo.jsonXmlType.parameterTypes().get(0).javaType().equals(HBaseColumn.class)) {
                columnColl = (Collection<HBaseColumn<?>>) propValue;

                if (!columnColl.isEmpty()) {
                    final byte[] qualifierBytes = toFamilyQualifierBytes(columnName);

                    final Type<?> valueType = propInfo.jsonXmlType.parameterTypes().get(0).elementType();

                    for (final HBaseColumn<?> e : columnColl) {
                        addVersionedColumnToPut(put, familyBytes, qualifierBytes, e, valueType, null, null);
                    }
                }
            } else if (propInfo.jsonXmlType.javaType().equals(HBaseColumn.class)) {
                column = (HBaseColumn<?>) propValue;
                addVersionedColumnToPut(put, familyBytes, toFamilyQualifierBytes(columnName), column, propInfo.jsonXmlType.parameterTypes().get(0), null, null);
            } else {
                addColumnToPut(put, familyBytes, toFamilyQualifierBytes(columnName), toValueBytes(propValue, propInfo.jsonXmlType));
            }
        }

        return put;
    }

    /**
     * Queues one versioned cell for {@code column}, unless its value is an empty value wrapper or a present one holding an
     * empty one whose empty cell would not read back as it (see {@code HBaseExecutor.isSkippedValue}).
     *
     * @param put the put to add the cell to
     * @param familyBytes the encoded column family bytes
     * @param qualifierBytes the encoded column qualifier bytes
     * @param column the versioned value
     * @param valueType the declared value type of the versioned property, as the read side resolves it for the same cell
     * @param legacyTextType the type whose legacy one-cell text the read side looks for in the cell (a versioned property of
     *        a generic nested bean whose value type wraps {@code byte[]}: see {@code HBaseExecutor.legacyVersionedTextType}),
     *        or {@code null} if it looks for none (every top-level versioned property)
     * @param mapPropInfo the versioned {@code Map} property {@code column} belongs to, whose declared key type must be able to
     *        hold the version when the cell is read back (see {@code HBaseExecutor.checkVersionKeyOnWrite}), or {@code null} for
     *        a single or {@code Collection} versioned property
     * @throws NullPointerException if {@code column} is {@code null}
     * @throws IllegalArgumentException if a cell is queued and {@code column}'s version is negative, or cannot be held by the key
     *         type of {@code mapPropInfo}
     */
    private static void addVersionedColumnToPut(final Put put, final byte[] familyBytes, final byte[] qualifierBytes, final HBaseColumn<?> column,
            final Type<?> valueType, final Type<?> legacyTextType, final PropInfo mapPropInfo) throws NullPointerException, IllegalArgumentException {
        final Object value = column.value();

        // Same rule as for a property holding the wrapper directly: an empty cell would read back as a present "" for a
        // String element, so this version writes no cell (every empty wrapper is skipped, as at the property level, and so is
        // a present one holding an empty one unless its empty cell reads back as itself). A null value is still written as an
        // empty cell, as before.
        if (!HBaseExecutor.isSkippedValue(value, valueType)) {
            if (mapPropInfo != null) {
                HBaseExecutor.checkVersionKeyOnWrite(column.version(), mapPropInfo);
            }

            addColumnToPut(put, familyBytes, qualifierBytes, column.version(), HBaseExecutor.toVersionedValueBytes(value, valueType, legacyTextType));
        }
    }

    // WHY the cleanup in these two helpers and in addColumn(byte[], ByteBuffer, long, ByteBuffer): a failed Put.addColumn leaves an
    // empty family entry behind; see AnyMutation.cleanupAddedEmptyFamily for the consequences and why the family count is compared.
    // The cleanup matters only for the addColumn calls on a live AnyPut: createPut (entity conversion) also goes through these
    // helpers, but its Put is local and discarded when a cell fails, so there the cleanup is never observable. It is kept on that
    // path too (one size() read per cell) rather than adding a second, cleanup-free pair of helpers.
    private static void addColumnToPut(final Put put, final byte[] family, final byte[] qualifier, final byte[] value) {
        final NavigableMap<byte[], List<Cell>> familyCellMap = put.getFamilyCellMap();
        final int familyCount = familyCellMap.size();

        try {
            put.addColumn(family, qualifier, value);
        } catch (final RuntimeException e) {
            cleanupAddedEmptyFamily(familyCellMap, familyCount, family);
            throw e;
        }
    }

    private static void addColumnToPut(final Put put, final byte[] family, final byte[] qualifier, final long ts, final byte[] value) {
        final NavigableMap<byte[], List<Cell>> familyCellMap = put.getFamilyCellMap();
        final int familyCount = familyCellMap.size();

        try {
            put.addColumn(family, qualifier, ts, value);
        } catch (final RuntimeException e) {
            cleanupAddedEmptyFamily(familyCellMap, familyCount, family);
            throw e;
        }
    }

    /**
     * Returns the underlying HBase Put object for direct access to native HBase operations.
     *
     * <p>This method provides access to the wrapped HBase Put instance, allowing for advanced
     * operations not directly exposed by the AnyPut fluent API. Use this method when you need
     * to access HBase-specific functionality or when integrating with existing HBase code that
     * expects the native Put type.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut anyPut = AnyPut.of("user123").addColumn("info", "name", "John");
     * Put hbasePut = anyPut.val();
     * byte[] row = hbasePut.getRow();                // bytes of "user123"
     * boolean same = anyPut.val() == anyPut.val();   // true: same underlying instance each call
     * table.put(hbasePut);                           // Use with native HBase API
     * }</pre>
     *
     * @return the underlying HBase Put object; never null
     * @see Put
     * @see #of(Put)
     */
    public Put val() {
        return put();
    }

    // Covariant overrides for fluent setters inherited from package-private AnyOperationWithAttributes / AnyMutation.
    // Chaining already worked without them (javac synthesises public bridge methods on this public subclass); declaring
    // them gives these setters public, non-erased return types of this class for Javadoc, IDEs and reflection, without
    // relying on compiler-synthesised bridges. Binary compatible: bridges with the old erased descriptors are still emitted.

    @Override
    public AnyPut setAttribute(final String name, final Object value) throws RuntimeException {
        return super.setAttribute(name, value);
    }

    @Override
    public AnyPut setId(final String id) throws IllegalArgumentException {
        return super.setId(id);
    }

    @Override
    public AnyPut setPriority(final int priority) {
        return super.setPriority(priority);
    }

    @Override
    public AnyPut setDurability(final Durability durability) throws IllegalArgumentException {
        return super.setDurability(durability);
    }

    @Override
    public AnyPut setTimestamp(final long timestamp) throws IllegalArgumentException {
        return super.setTimestamp(timestamp);
    }

    @Override
    public AnyPut setClusterIds(final List<UUID> clusterIds) throws IllegalArgumentException, NullPointerException {
        return super.setClusterIds(clusterIds);
    }

    @Override
    public AnyPut setCellVisibility(final CellVisibility expression) throws IllegalArgumentException, NullPointerException {
        return super.setCellVisibility(expression);
    }

    @Override
    public AnyPut setACL(final String user, final Permission perms) throws IllegalArgumentException {
        return super.setACL(user, perms);
    }

    @Override
    public AnyPut setACL(final Map<String, Permission> perms) throws IllegalArgumentException, NullPointerException {
        return super.setACL(perms);
    }

    @Override
    public AnyPut setTTL(final long ttl) throws UnsupportedOperationException {
        return super.setTTL(ttl);
    }

    /**
     * Adds a single cell (column value) to this put using string identifiers.
     *
     * <p>The family, qualifier, and value are converted from their Java types to byte arrays using
     * {@link HBaseExecutor}'s standard conversion mechanisms. The value can be any supported Java
     * type — {@link String}, {@link Integer}, {@link Long}, {@link java.util.Date}, byte arrays, etc.</p>
     *
     * <p>This variant uses the Put's default timestamp at the time of the call — the one it was
     * constructed with or last set via {@link #setTimestamp(long)} (or
     * {@code HConstants.LATEST_TIMESTAMP} when none was supplied, in which case the region server
     * stamps the cell when the mutation is applied). Every call appends a cell to this client-side
     * Put, even when the family and qualifier repeat. To create intentional multiple versions of
     * the same column, use {@link #addColumn(String, String, long, Object)} with distinct
     * timestamps; do not rely on the resolution order of duplicate coordinates.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut put = AnyPut.of("user123")
     *     .addColumn("info", "name", "John Doe")             // String value; returns the same AnyPut
     *     .addColumn("info", "age", 30)                      // Integer value
     *     .addColumn("stats", "balance", 1000.50)            // Double value
     *     .addColumn("meta", "created", new Date());         // Date value
     * boolean stored = put.has("info", "name", "John Doe");  // true
     *
     * // A null value is permitted and stored as an empty value.
     * AnyPut p2 = AnyPut.of("row").addColumn("info", "q", (Object) null);
     * int size = p2.size();   // 1 (the cell is still added)
     * }</pre>
     *
     * @param family the column family name; must not be null or empty (not validated
     *               client-side; an invalid family causes the put to fail when it is executed
     *               against the table — in a single put, a {@code null} family already fails while
     *               HBase builds the request, with a {@code NullPointerException}; a batch put, whose
     *               cells travel in the RPC cell block, sends it as an empty family with the client's
     *               default {@code KeyValueCodec} — a custom {@code hbase.client.rpc.codec} may differ)
     * @param qualifier the column qualifier name; may be {@code null} to denote an empty qualifier
     * @param value the value to store; automatically converted to bytes ({@code null} is permitted
     *              and stored as an empty value; a value with no string form, such as an empty
     *              {@code Optional}, is stored like {@code null}). A {@code byte[]} held by a value wrapper
     *              ({@code Optional.of(bytes)}) is stored as the cell of a wrapper-of-{@code byte[]} entity property: its raw
     *              bytes, or the text form of those bytes ({@code "[]"}, {@code "[91, 93]"}) if the array is empty or is itself
     *              such text (see {@link HBaseExecutor}, "Byte-array conversion"); pass the bare {@code byte[]} for raw bytes
     * @return this {@code AnyPut} instance, to allow fluent method chaining
     * @throws IllegalArgumentException if this put's default timestamp is negative (possible only when it wraps or copies a native
     *         {@code Put} built with {@code Put(byte[], long, NavigableMap)}, which does not validate it), or the encoded column family
     *         exceeds 127 bytes or the cell exceeds HBase's maximum size; a family entry this call added is removed again first, so the
     *         failed call leaves no empty family behind
     * @throws RuntimeException if converting {@code value} to bytes invokes a failing string conversion
     * @see #addColumn(String, String, long, Object)
     * @see #addColumn(byte[], byte[], byte[])
     */
    public AnyPut addColumn(final String family, final String qualifier, final Object value) throws IllegalArgumentException, RuntimeException {
        return addColumn(toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier), toValueBytes(value));
    }

    /**
     * Adds a single cell (column value) with an explicit timestamp to this put.
     *
     * <p>The explicit timestamp becomes part of the cell key, so this variant can be used to write
     * multiple versions of the same {@code (family, qualifier)} pair in a single Put by calling it
     * with distinct timestamps. A repeated {@code (family, qualifier, ts)} tuple queues another
     * cell too, so callers should avoid duplicates rather than depend on which value wins.</p>
     *
     * <p>Use this method to insert data with a specific point-in-time version — for example, when
     * backdating data or implementing event-sourcing patterns.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long eventTime = 1609459200000L;  // Jan 1, 2021 00:00:00
     * AnyPut put = AnyPut.of("user123")
     *     .addColumn("events", "login", eventTime, "NYC")           // returns the same AnyPut
     *     .addColumn("events", "action", eventTime, "view_dashboard");
     * boolean stored = put.has("events", "login", eventTime, "NYC");   // true
     *
     * // Edge: a negative timestamp is rejected.
     * AnyPut.of("row").addColumn("cf", "q", -1L, "v");   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name; must not be null or empty (not validated
     *               client-side; an invalid family causes the put to fail when it is executed
     *               against the table — in a single put, a {@code null} family already fails while
     *               HBase builds the request, with a {@code NullPointerException}; a batch put, whose
     *               cells travel in the RPC cell block, sends it as an empty family with the client's
     *               default {@code KeyValueCodec} — a custom {@code hbase.client.rpc.codec} may differ)
     * @param qualifier the column qualifier name; may be {@code null} to denote an empty qualifier
     * @param ts the timestamp for this cell (milliseconds since epoch); must be non-negative
     * @param value the value to store; automatically converted to bytes ({@code null} is permitted and
     *              stored as an empty value; a value with no string form, such as an empty {@code Optional},
     *              is stored like {@code null}). A {@code byte[]} held by a value wrapper is stored as described at
     *              {@link #addColumn(String, String, Object)}
     * @return this {@code AnyPut} instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code ts} is negative, or the encoded column family exceeds 127 bytes or the cell exceeds HBase's
     *         maximum size; a family entry this call added is removed again first, so the failed call leaves no empty family behind
     * @throws RuntimeException if converting {@code value} to bytes invokes a failing string conversion
     * @see #addColumn(String, String, Object)
     * @see #of(Object, long)
     */
    public AnyPut addColumn(final String family, final String qualifier, final long ts, final Object value) throws IllegalArgumentException, RuntimeException {
        return addColumn(toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier), ts, toValueBytes(value));
    }

    /**
     * Adds a single cell (column value) to this put using raw byte-array identifiers.
     *
     * <p>This method provides direct byte-array access for maximum performance when callers
     * already have pre-converted byte arrays, avoiding the overhead of string-to-bytes conversion.
     * Useful in performance-critical paths or when working with pre-encoded column identifiers and
     * values.</p>
     *
     * <p>This variant uses the Put's default timestamp at the time of the call — the one it was
     * constructed with or last set via {@link #setTimestamp(long)} (or
     * {@code HConstants.LATEST_TIMESTAMP} if none was supplied). Successive calls with the same
     * {@code (family, qualifier)} still queue separate cells in the Put; use
     * {@link #addColumn(byte[], byte[], long, byte[])} with distinct timestamps to write
     * intentional multiple versions.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] family = Bytes.toBytes("info");
     * byte[] qualifier = Bytes.toBytes("name");
     * byte[] value = Bytes.toBytes("John Doe");
     * AnyPut put = AnyPut.of("user123").addColumn(family, qualifier, value);   // returns the same AnyPut
     * boolean stored = put.has(family, qualifier, value);                      // true
     *
     * // A null qualifier denotes an empty qualifier; a null value is permitted.
     * AnyPut p2 = AnyPut.of("row").addColumn(family, null, (byte[]) null);
     * int size = p2.size();   // 1 (the cell is still added)
     * }</pre>
     *
     * @param family the column family name as a byte array; must not be null or empty (not validated
     *               client-side; an invalid family causes the put to fail when it is executed
     *               against the table — in a single put, a {@code null} family already fails while
     *               HBase builds the request, with a {@code NullPointerException}; a batch put, whose
     *               cells travel in the RPC cell block, sends it as an empty family with the client's
     *               default {@code KeyValueCodec} — a custom {@code hbase.client.rpc.codec} may differ)
     * @param qualifier the column qualifier as a byte array; may be {@code null} to denote an
     *                  empty qualifier
     * @param value the value as a byte array; may be {@code null}
     * @return this {@code AnyPut} instance, to allow fluent method chaining
     * @throws IllegalArgumentException if this put's default timestamp is negative (possible only when it wraps or copies a native
     *         {@code Put} built with {@code Put(byte[], long, NavigableMap)}, which does not validate it), or the encoded column family
     *         exceeds 127 bytes or the cell exceeds HBase's maximum size; a family entry this call added is removed again first, so the
     *         failed call leaves no empty family behind
     * @see #addColumn(String, String, Object)
     * @see #addColumn(byte[], byte[], long, byte[])
     */
    public AnyPut addColumn(final byte[] family, final byte[] qualifier, final byte[] value) throws IllegalArgumentException {
        addColumnToPut(put(), family, qualifier, value);

        return this;
    }

    /**
     * Adds a single cell with explicit timestamp to this put using raw byte-array identifiers.
     *
     * <p>The explicit timestamp becomes part of the cell key, so this variant can write multiple
     * versions of the same {@code (family, qualifier)} pair in one Put by calling it with
     * distinct timestamps. Repeating the same {@code (family, qualifier, ts)} tuple queues a
     * duplicate coordinate and should be avoided. Ideal for high-throughput, time-versioned data
     * ingestion with pre-encoded identifiers.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] family = Bytes.toBytes("events");
     * byte[] qualifier = Bytes.toBytes("action");
     * byte[] value = Bytes.toBytes("login");
     * long timestamp = 1609459200000L;
     * AnyPut put = AnyPut.of("user123").addColumn(family, qualifier, timestamp, value);   // returns the same AnyPut
     * boolean stored = put.has(family, qualifier, timestamp, value);                      // true
     *
     * // Edge: a negative timestamp is rejected.
     * AnyPut.of("row").addColumn(family, qualifier, -1L, value);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name as a byte array; must not be null or empty (not validated
     *               client-side; an invalid family causes the put to fail when it is executed
     *               against the table — in a single put, a {@code null} family already fails while
     *               HBase builds the request, with a {@code NullPointerException}; a batch put, whose
     *               cells travel in the RPC cell block, sends it as an empty family with the client's
     *               default {@code KeyValueCodec} — a custom {@code hbase.client.rpc.codec} may differ)
     * @param qualifier the column qualifier as a byte array; may be {@code null}
     * @param ts the timestamp for this cell (milliseconds since epoch); must be non-negative
     * @param value the value as a byte array; may be {@code null}
     * @return this {@code AnyPut} instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code ts} is negative, or the encoded column family exceeds 127 bytes or the cell exceeds HBase's
     *         maximum size; a family entry this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addColumn(byte[], byte[], byte[])
     * @see #addColumn(String, String, long, Object)
     */
    public AnyPut addColumn(final byte[] family, final byte[] qualifier, final long ts, final byte[] value) throws IllegalArgumentException {
        addColumnToPut(put(), family, qualifier, ts, value);

        return this;
    }

    /**
     * Adds a single cell with explicit timestamp to this put using {@link ByteBuffer} qualifier
     * and value.
     *
     * <p>The bytes between each buffer's current position and limit are copied into the queued
     * cell. Both non-null buffers are consumed by relative reads, so their positions advance to
     * their limits; pass duplicates if their positions must be preserved.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] familyBytes = Bytes.toBytes("data");
     * ByteBuffer qualifier = ByteBuffer.wrap(Bytes.toBytes("value"));
     * ByteBuffer value = ByteBuffer.wrap(Bytes.toBytes("payload"));
     * long timestamp = 1609459200000L;
     *
     * AnyPut put = AnyPut.of("user123").addColumn(familyBytes, qualifier, timestamp, value);   // returns the same AnyPut
     * boolean stored = put.has(Bytes.toBytes("data"), Bytes.toBytes("value"), timestamp);      // true
     * boolean consumed = qualifier.position() == qualifier.limit()
     *                 && value.position() == value.limit();                                    // true
     *
     * // Edge: a negative timestamp is rejected.
     * AnyPut.of("row").addColumn(familyBytes, qualifier, -1L, value);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name as a byte array; must not be null or empty (not validated
     *               client-side; an invalid family causes the put to fail when it is executed
     *               against the table — in a single put, a {@code null} family already fails while
     *               HBase builds the request, with a {@code NullPointerException}; a batch put, whose
     *               cells travel in the RPC cell block, sends it as an empty family with the client's
     *               default {@code KeyValueCodec} — a custom {@code hbase.client.rpc.codec} may differ)
     * @param qualifier the column qualifier as a ByteBuffer; may be null for an empty qualifier;
     *                  a non-null buffer is consumed
     * @param ts the timestamp for this cell (milliseconds since epoch); must be non-negative
     * @param value the value as a ByteBuffer; may be null for an empty value; a non-null buffer is consumed
     * @return this {@code AnyPut} instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code ts} is negative, or the encoded column family exceeds 127 bytes or the cell exceeds HBase's
     *         maximum size; a family entry this call added is removed again first, so the failed call leaves no empty family behind (and
     *         consumes neither buffer)
     * @see #addColumn(byte[], byte[], long, byte[])
     * @see ByteBuffer
     */
    public AnyPut addColumn(final byte[] family, final ByteBuffer qualifier, final long ts, final ByteBuffer value) throws IllegalArgumentException {
        final Put put = put();
        final NavigableMap<byte[], List<Cell>> familyCellMap = put.getFamilyCellMap();
        final int familyCount = familyCellMap.size();

        try {
            put.addColumn(family, qualifier, ts, value);
        } catch (final RuntimeException e) {
            cleanupAddedEmptyFamily(familyCellMap, familyCount, family);
            throw e;
        }

        return this;
    }

    /**
     * Adds a pre-constructed {@link Cell} to this put.
     *
     * <p>This advanced method allows adding a fully constructed HBase {@link Cell} directly to the
     * Put, providing precise control over all cell attributes including timestamp, type, tags, and
     * sequence id. Use this when you need exact control over cell construction or when handing
     * cells received from another operation (for example, a scanner's {@code CellScanner}) into
     * this Put.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] row = Bytes.toBytes("user123");
     * Cell cell = new KeyValue(row, Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("John Doe"));
     *
     * AnyPut put = AnyPut.of("user123").add(cell);   // returns the same AnyPut
     * boolean stored = put.has("info", "name");      // true
     *
     * // Edge: a cell whose row key differs from this Put's row key is rejected.
     * Cell wrongRow = new KeyValue(Bytes.toBytes("other"), Bytes.toBytes("info"),
     *                              Bytes.toBytes("n"), Bytes.toBytes("v"));
     * AnyPut.of("user123").add(wrongRow);            // throws IOException
     * }</pre>
     *
     * @param cell the Cell to add; must not be null and must have the same row key as this put
     * @return this {@code AnyPut} instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code cell} is {@code null}, or the matching cell has a null or empty column family
     * @throws IOException if the cell's row key does not match this mutation's row key
     * @see Cell
     * @see Put#add(Cell)
     * @see #addColumn(String, String, Object)
     */
    public AnyPut add(final Cell cell) throws IllegalArgumentException, IOException {
        N.checkArgNotNull(cell, cs.cell);

        put().add(cell);

        return this;
    }

    /**
     * Sets a custom attribute on this put using a raw byte-array value. This overload bypasses
     * {@link HBaseExecutor#toRawBytes(Object)} and stores the supplied array directly on the
     * wrapped HBase {@link Put}; a {@code null} value clears the attribute.
     *
     * <p>For a {@code byte[]} argument, this is observationally equivalent to
     * {@link #setAttribute(String, Object)} (since {@code toRawBytes}
     * returns {@code byte[]} arguments as-is), but its presence avoids the {@code Object}-overload
     * dispatch path and makes the byte-array intent explicit at the call site. It also keeps the
     * {@code setAttribute} surface uniform with {@link AnyAppend#setAttribute(String, byte[])} and
     * {@link AnyIncrement#setAttribute(String, byte[])}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut put = AnyPut.of("user123");
     * put.setAttribute("trace_id", Bytes.toBytes("trace-12345"));   // returns the same AnyPut; getAttribute("trace_id") -> "trace-12345" bytes
     * put.setAttribute("priority", Bytes.toBytes("high"));          // returns the same AnyPut; attribute stored
     *
     * put.setAttribute("trace_id", (byte[]) null);       // returns the same AnyPut; clears the "trace_id" attribute
     * }</pre>
     *
     * @param name the attribute name
     * @param value the attribute value as a raw byte array; may be {@code null} to clear it
     * @return this AnyPut instance, to allow fluent method chaining
     * @see #getAttribute(String)
     * @see #setAttribute(String, Object)
     */
    public AnyPut setAttribute(final String name, final byte[] value) {
        put().setAttribute(name, value);

        return this;
    }

    /**
     * Returns the hash code value for this AnyPut instance.
     *
     * <p>The hash code is based on the underlying HBase Put object and is consistent
     * with the {@link #equals(Object)} method (both are identity-based on the wrapped Put).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut a = AnyPut.of("rowKey").addColumn("info", "name", "John");
     * assert a.hashCode() == a.hashCode();   // true (stable; delegates to the wrapped HBase Put)
     *
     * // Identity-based: two distinct puts built the same way are not equal and need not
     * // share a hash code:
     * AnyPut b = AnyPut.of("rowKey").addColumn("info", "name", "John");
     * a.equals(b);                    // returns false
     * }</pre>
     *
     * @return the hash code value for this AnyPut
     * @see #equals(Object)
     */
    @Override
    public int hashCode() {
        return put().hashCode();
    }

    /**
     * Compares this AnyPut instance with another object for equality.
     *
     * <p>The comparison is delegated to the underlying HBase {@link Put#equals(Object)}. Note that
     * {@code Put.equals} does <i>not</i> perform a deep structural value comparison: two separately
     * constructed Puts are not reported as equal even when they carry the same row key and identical
     * cells. In practice, therefore, {@code equals} returns {@code true} only for the same instance
     * (or instances backed by the same {@link Put}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut put = AnyPut.of("user123").addColumn("info", "name", "John");
     * boolean selfEqual = put.equals(put);   // returns true (same instance)
     *
     * // Two separately built puts are NOT equal, even with identical row and cells:
     * AnyPut p1 = AnyPut.of("user123").addColumn("info", "name", 100L, "John");
     * AnyPut p2 = AnyPut.of("user123").addColumn("info", "name", 100L, "John");
     * boolean equal = p1.equals(p2);         // returns false
     *
     * // A non-AnyPut object (or null) is never equal:
     * boolean other = put.equals("not an AnyPut");   // returns false
     * boolean isNull = put.equals(null);             // returns false
     * }</pre>
     *
     * @param obj the object to compare with
     * @return {@code true} if the specified object is an {@code AnyPut} whose underlying {@link Put}
     *         is equal to this one's, {@code false} otherwise
     * @see #hashCode()
     */
    @SuppressFBWarnings
    @Override
    public boolean equals(final Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj instanceof final AnyPut other) {
            return put().equals(other.put());
        }

        return false;
    }

    /**
     * Returns a string representation of this AnyPut instance.
     *
     * <p>The string representation is delegated to the underlying HBase Put object and includes
     * structural information such as the row key, column families, qualifiers, timestamps, and
     * value lengths. It does not expose the cell value bytes.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut a = AnyPut.of("rowKey").addColumn("info", "name", "John");
     * String s = a.toString();        // delegates to Put.toString(); never null
     * s.contains("rowKey");           // returns true (the row key appears in the description)
     * }</pre>
     *
     * @return a string representation of the put operation
     * @throws NullPointerException if the wrapped put has a null family cell map, a null cell list or a null cell that falls within
     *         the column-description limit
     * @throws IllegalArgumentException if the stored TTL attribute is shorter than eight bytes
     */
    @Override
    public String toString() throws NullPointerException, IllegalArgumentException {
        return put().toString();
    }

    /**
     * Converts a collection of entities or AnyPut instances to native HBase Put objects.
     *
     * <p>This utility method converts a mixed collection of Java entity objects and AnyPut
     * instances to native HBase Put objects suitable for batch operations. Entity objects
     * are automatically converted using the default camelCase naming policy, while
     * AnyPut instances have their underlying Put objects extracted and native Put elements are returned as they are. Any other
     * HBase operation or {@code Any*} wrapper element is rejected. This is useful for
     * batch put operations with the native HBase client API.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<Object> mixed = new ArrayList<>();
     * mixed.add(new User("user1", "John", "j@x"));                      // Entity
     * mixed.add(new User("user2", "Jane", "ja@x"));                     // Entity
     * AnyPut anyPut = AnyPut.of("user3").addColumn("info", "name", "Bob");
     * mixed.add(anyPut);                                                // AnyPut
     * Put nativePut = new Put(Bytes.toBytes("user4")).addColumn(Bytes.toBytes("info"), Bytes.toBytes("name"), Bytes.toBytes("Dan"));
     * mixed.add(nativePut);                                             // Put
     *
     * List<Put> puts = AnyPut.toPut(mixed);
     * int count = puts.size();                         // 4
     * boolean sameRef = puts.get(2) == anyPut.val();   // true: AnyPut.val() returned directly
     * boolean samePut = puts.get(3) == nativePut;      // true: a Put element is returned as is
     * table.put(puts);                                 // Batch put with native HBase API
     *
     * // Edge: an empty collection yields an empty list.
     * List<Put> none = AnyPut.toPut(Collections.emptyList());   // size() == 0
     *
     * // Edge: a null collection is rejected.
     * AnyPut.toPut(null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the collection of entities, AnyPut and/or Put instances to convert; must not be null and must not contain null elements
     * @return a list of native HBase Put objects, in iteration order of {@code entities}
     * @throws IllegalArgumentException if {@code entities} or one of its elements is {@code null}, an element is an HBase operation
     *         ({@code Operation}/{@code Row}) or {@code Any*} wrapper other than a {@code Put} or {@code AnyPut}, an entity to convert is not a
     *         bean or has missing, multiple or unsupported row-key properties, its row-key value is null, empty or exceeds 32,767 bytes, a
     *         column version is negative, or an encoded column family exceeds 127 bytes
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value to bytes fails
     * @see #toPut(Collection, NamingPolicy)
     * @see #create(Collection)
     * @see Put
     */
    public static List<Put> toPut(final Collection<?> entities) throws IllegalArgumentException, NullPointerException, RuntimeException {
        return toPut(entities, NamingPolicy.CAMEL_CASE);
    }

    /**
     * Converts a collection of entities or AnyPut instances to native HBase Put objects with custom naming policy.
     *
     * <p>This utility method performs the same conversion as {@link #toPut(Collection)} but allows
     * specifying a custom naming policy for entity-to-column name conversion. This is useful when
     * working with entities that need specific naming conventions like SNAKE_CASE or UPPER_CAMEL_CASE. AnyPut and native Put
     * elements are passed through as by {@link #toPut(Collection)}; the naming policy is not applied to them.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<User> users = Arrays.asList(new User("u1", "Alice", "a@x"));
     *
     * // Convert entities using snake_case naming
     * List<Put> puts = AnyPut.toPut(users, NamingPolicy.SNAKE_CASE);
     * byte[] row = puts.get(0).getRow();   // bytes of "u1"
     * table.put(puts);                     // All column names will be in snake_case
     *
     * // Edge: a null collection is rejected.
     * AnyPut.toPut(null, NamingPolicy.CAMEL_CASE);   // throws IllegalArgumentException
     *
     * // Edge: a null naming policy is rejected.
     * AnyPut.toPut(users, (NamingPolicy) null);      // throws IllegalArgumentException
     * }</pre>
     *
     * @param entities the collection of entities, AnyPut and/or Put instances to convert; must not be null and must not contain null elements
     * @param namingPolicy the naming policy for property-to-column name conversion; must not be null
     * @return a list of native HBase Put objects, in iteration order of {@code entities}
     * @throws IllegalArgumentException if {@code entities} or one of its elements or {@code namingPolicy} is {@code null}, an element is an
     *         HBase operation ({@code Operation}/{@code Row}) or {@code Any*} wrapper other than a {@code Put} or {@code AnyPut}, an entity to
     *         convert is not a bean or has missing, multiple or unsupported row-key properties, its row-key value is null, empty or exceeds
     *         32,767 bytes, a column version is negative or does not fit its versioned map's key type, or an encoded column family exceeds 127 bytes
     * @throws NullPointerException if a versioned column collection or map contains a null {@code HBaseColumn}
     * @throws RuntimeException if reading an entity property or converting a row key or column value to bytes fails
     * @see #toPut(Collection)
     * @see #create(Collection, NamingPolicy)
     * @see NamingPolicy
     */
    public static List<Put> toPut(final Collection<?> entities, final NamingPolicy namingPolicy)
            throws IllegalArgumentException, NullPointerException, RuntimeException {
        N.checkArgNotNull(entities, cs.entities);

        for (final Object entity : entities) {
            N.checkArgNotNull(entity, cs.entity);
        }
        N.checkArgNotNull(namingPolicy, cs.namingPolicy);

        final List<Put> puts = new ArrayList<>(entities.size());
        Class<?> cachedClass = null;
        PutEntityMeta cachedMeta = null;

        for (final Object entity : entities) {
            if (entity instanceof AnyPut anyPut) {
                puts.add(anyPut.val());
            } else if (entity instanceof Put put) {
                puts.add(put);
            } else {
                checkNotOperation(entity);
                checkNotMap(entity);

                final Class<?> cls = entity.getClass();

                if (cls != cachedClass) {
                    cachedMeta = resolvePutEntityMeta(cls, null, namingPolicy);
                    cachedClass = cls;
                }

                puts.add(createPut(entity, namingPolicy, cachedMeta));
            }
        }

        return puts;
    }
}
