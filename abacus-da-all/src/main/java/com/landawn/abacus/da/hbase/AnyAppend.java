/*
 * Copyright (C) 2020 HaiYang Li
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
import static com.landawn.abacus.da.hbase.HBaseExecutor.toRawBytes;
import static com.landawn.abacus.da.hbase.HBaseExecutor.toRowKeyBytesFromUnwrapped;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.UUID;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.CellVisibility;

import com.landawn.abacus.annotation.SuppressFBWarnings;
import com.landawn.abacus.da.ValueWrappers;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.util.N;

/**
 * Fluent builder wrapper for HBase {@link Append} operations. Each {@link #addColumn} call queues
 * a byte-array concatenation that the region server applies atomically as a single
 * read-modify-write — the supplied bytes are appended verbatim to the end of the cell's existing
 * value, with no parsing, addition, or other interpretation.
 *
 * <p><strong>Append vs. Increment:</strong> {@code Append} performs a bytewise concatenation; it
 * is <em>not</em> a counter operation. To atomically add to a numeric value use
 * {@link AnyIncrement} instead. For example, appending {@code Bytes.toBytes(1L)} to a cell that
 * already contains {@code Bytes.toBytes(1L)} produces a 16-byte value whose first 8 bytes decode to
 * {@code 1} — it does not produce {@code 2}.</p>
 *
 * <h2>Usage Examples</h2>
 *
 * <h3>Basic Value Appending</h3>
 * <pre>{@code
 * // Append string fragments to build a log entry
 * AnyAppend logAppend = AnyAppend.of("user123")
 *                                .addColumn("logs", "activity", "login at " + new Date());
 *
 * // Append multiple columns in a single round-trip
 * AnyAppend multiAppend = AnyAppend.of("user123")
 *                                  .addColumn("timeline", "posts", "New post at " + timestamp)
 *                                  .addColumn("audit", "trail", "ACTION:POST_CREATED;");
 * }</pre>
 *
 * <h3>Performance-Optimized Appends</h3>
 * <pre>{@code
 * // Skip the response payload for higher throughput
 * AnyAppend performanceAppend = AnyAppend.of("high_volume_key")
 *                                        .setReturnResults(false)
 *                                        .addColumn("data", "stream", newData);
 *
 * // Restrict the pre-append read to a time range
 * long startOfDay = System.currentTimeMillis() / 86400000 * 86400000;
 * long endOfDay = startOfDay + 86400000;
 * AnyAppend timeRangeAppend = AnyAppend.of("daily_log")
 *                                      .setTimeRange(startOfDay, endOfDay)
 *                                      .addColumn("logs", "events", "evt;");
 * }</pre>
 *
 * <h3>Advanced Construction Patterns</h3>
 * <pre>{@code
 * // Construct from a pre-computed byte-array row key
 * byte[] rowKeyBytes = Bytes.toBytes("high_perf_row");
 * AnyAppend byteAppend = AnyAppend.of(rowKeyBytes)
 *                                 .addColumn("data", "values", newBytes);
 *
 * // Use only a slice of a composite key
 * AnyAppend sliceAppend = AnyAppend.of(compositeKey, 0, prefixLength)
 *                                  .addColumn("logs", "hits", "h;");
 *
 * // Copy an existing Append and extend it
 * AnyAppend copiedAppend = AnyAppend.of(existingAppend.val())
 *                                   .addColumn("additional", "data", moreData);
 * }</pre>
 *
 * <h3>Key features</h3>
 * <ul>
 * <li><strong>Per-row atomicity</strong>: the server applies all queued cells in one
 *     read-modify-write against the target row</li>
 * <li><strong>Type conversion</strong>: Java objects are encoded to bytes via {@link HBaseExecutor}</li>
 * <li><strong>Performance control</strong>: {@link #setReturnResults(boolean)} can suppress the
 *     post-append result payload</li>
 * <li><strong>Time-range filtering</strong>: {@link #setTimeRange(long, long)} narrows the read
 *     that precedes the append</li>
 * </ul>
 *
 * <h3>Typical use cases</h3>
 * <ul>
 * <li><strong>Activity logs / audit trails</strong>: appending event strings to a per-user cell</li>
 * <li><strong>Stream accumulation</strong>: appending serialized records to an append-only cell</li>
 * <li><strong>Configuration merging</strong>: appending additional configuration fragments</li>
 * </ul>
 * <p>For numeric counters (page views, session counts, hit counts) use {@link AnyIncrement}, not
 * {@code AnyAppend}.</p>
 *
 * <h3>HBase Append semantics</h3>
 * <ul>
 * <li><strong>Atomicity</strong>: single-row atomic; safe under concurrent access</li>
 * <li><strong>Grouping</strong>: requested column updates are applied while holding the same row lock</li>
 * <li><strong>Existence</strong>: a new cell is created when the column did not previously exist</li>
 * <li><strong>Versioning</strong>: each append writes a new version. When the column already has a
 *     cell, the server stamps the new version {@code max(existingTimestamp + 1, serverTime)} and
 *     ignores any timestamp set via {@link #setTimestamp(long)}; only when the column has no cell
 *     yet is such a timestamp (set before the cell is added) kept, otherwise the server time is
 *     used</li>
 * </ul>
 *
 * @see AnyPut
 * @see AnyIncrement
 * @see HBaseExecutor#append(String, AnyAppend)
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API Documentation</a>
 * @see org.apache.hadoop.hbase.client.Append
 */
public final class AnyAppend extends AnyMutation<AnyAppend> {

    /**
     * Package-private constructor: prefer {@link #of(Object)}. Wraps a new HBase {@link Append}
     * for the given row key, which is converted to bytes via {@link HBaseExecutor}.
     *
     * @param rowKey the row key for the append operation
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyAppend(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        super(new Append(toNonNullRowKeyBytes(rowKey)));
    }

    /**
     * Package-private constructor: prefer {@link #of(byte[])}. Wraps a new HBase {@link Append}
     * for the given byte-array row key.
     *
     * @param rowKey the row key as a byte array; must not be {@code null}
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, empty, or longer than 32,767 bytes
     */
    AnyAppend(final byte[] rowKey) throws IllegalArgumentException {
        super(new Append(N.checkArgNotNull(rowKey, cs.rowKey)));
    }

    /**
     * Package-private constructor: prefer {@link #of(byte[], int, int)}. Wraps a new HBase
     * {@link Append} that uses a slice of {@code rowKey} as its row key.
     *
     * @param rowKey the byte array containing the row key data
     * @param rowOffset the starting position within {@code rowKey} (0-based)
     * @param rowLength the number of bytes to use from {@code rowKey}
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, or {@code rowLength} is zero or exceeds 32,767 bytes
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the end of {@code rowKey}
     */
    AnyAppend(final byte[] rowKey, final int rowOffset, final int rowLength)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException {
        super(new Append(rowKey, rowOffset, rowLength));
    }

    /**
     * Package-private constructor: prefer {@link #of(Object, int, int)}. Wraps a new HBase
     * {@link Append} that uses a slice of the row key's byte representation as its row key. The
     * row key is converted to bytes via {@link HBaseExecutor} before slicing.
     *
     * @param rowKey the row key object whose byte representation will be sliced
     * @param rowOffset the starting position within the converted row-key bytes (0-based)
     * @param rowLength the number of bytes to use from the converted row-key bytes
     * @throws IllegalArgumentException if {@code rowKey} converts to {@code null} or is an HBase operation or {@code Any*}
     *         wrapper (bare or held by a present value wrapper), or {@code rowLength} is zero or exceeds 32,767 bytes
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the converted row bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyAppend(final Object rowKey, final int rowOffset, final int rowLength)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException, RuntimeException {
        super(createSlicedAppend(rowKey, rowOffset, rowLength));
    }

    // Slice a ByteBuffer row key directly without materializing all remaining bytes first.
    private static Append createSlicedAppend(final Object rowKey, final int rowOffset, final int rowLength) {
        final Object held = ValueWrappers.unwrap(rowKey);
        if (held instanceof final ByteBuffer buf) {
            return new Append(sliceByteBufferOrThrow(buf, rowOffset, rowLength), 0, rowLength);
        }

        return new Append(toRowKeyBytesFromUnwrapped(rowKey, held), rowOffset, rowLength);
    }

    /**
     * Package-private constructor: prefer {@link #of(byte[], long, NavigableMap)}. Wraps a new
     * HBase {@link Append} pre-populated with the given family map and timestamp.
     *
     * @param rowKey the row key as a byte array
     * @param timestamp the non-negative default timestamp for new cells. Existing cells keep their own timestamps.
     * @param familyMap a pre-populated map of column families to their cells, ordered by {@code Bytes.BYTES_COMPARATOR} (with a
     *                  naturally ordered map, every later {@code has} and {@code get} call throws {@link ClassCastException}, and
     *                  so does every {@code addColumn} and {@code add} call that passes HBase's own argument checks: a null
     *                  family, for example, is still an {@code IllegalArgumentException})
     * @throws IllegalArgumentException if the timestamp is negative, a family key is null, empty or longer than 127 bytes,
     *         {@code rowKey} or {@code familyMap} is {@code null}, or {@code rowKey} is empty or longer than
     *         32,767 bytes
     */
    AnyAppend(final byte[] rowKey, final long timestamp, final NavigableMap<byte[], List<Cell>> familyMap) throws IllegalArgumentException {
        super(new Append(checkRowLength(N.checkArgNotNull(rowKey, cs.rowKey)), checkTimestamp(timestamp), checkFamilyMap(familyMap)));
    }

    /**
     * Copies the native mutation using the same rules as {@link #of(Append)}.
     *
     * @param appendToCopy the existing {@link Append} to copy
     * @throws IllegalArgumentException if {@code appendToCopy} or its durability is {@code null}
     * @throws NullPointerException if {@code appendToCopy}'s family cell map is {@code null} (see {@code Mutation.setFamilyCellMap}) or
     *         contains a null cell list, or it carries an attribute with a {@code null} name
     */
    AnyAppend(final Append appendToCopy) throws IllegalArgumentException, NullPointerException {
        super(copyMutation(appendToCopy, cs.appendToCopy, Append::new));
    }

    private Append append() {
        return (Append) op;
    }

    /**
     * Creates a new AnyAppend instance for the specified row key.
     *
     * <p>This factory method creates an append operation for the given row key. The row key
     * will be converted to bytes via {@link HBaseExecutor}. This is the
     * most commonly used factory method for creating append operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyAppend append = AnyAppend.of("user123");            // returns a new AnyAppend; row = "user123"
     * append.addColumn("logs", "activity", "login;");        // returns the same AnyAppend (for chaining); queues the append
     *
     * AnyAppend numKey = AnyAppend.of(1001L);                // returns a new AnyAppend; numeric key encoded to bytes
     * AnyAppend.of((Object) null);                           // throws IllegalArgumentException (null row key)
     * AnyAppend.of(Optional.empty());                        // throws IllegalArgumentException (converts to no bytes)
     * }</pre>
     *
     * @param rowKey the row key to append data to; converted to bytes automatically
     * @return a new AnyAppend instance configured for the specified row
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (not a row-key value), or an empty value wrapper (such as an empty {@code Optional}, which
     *         converts to no bytes), or its byte representation is empty or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #addColumn(String, String, Object)
     */
    public static AnyAppend of(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        return new AnyAppend(rowKey);
    }

    /**
     * Creates a new AnyAppend instance for the specified byte array row key.
     *
     * <p>This factory method creates an append operation using a pre-computed byte array
     * as the row key. This is more efficient than the Object version when you already
     * have the row key in byte array format, as it avoids the conversion overhead.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] keyBytes = Bytes.toBytes("user123");
     * AnyAppend append = AnyAppend.of(keyBytes);             // returns a new AnyAppend; row = a copy of keyBytes
     * append.addColumn("logs", "activity", "login;");        // returns the same AnyAppend (for chaining)
     *
     * AnyAppend.of((byte[]) null);                           // throws IllegalArgumentException (null row key)
     * AnyAppend.of(new byte[0]);                             // throws IllegalArgumentException (empty row key)
     * }</pre>
     *
     * @param rowKey the row key as a byte array; must not be {@code null} or empty
     * @return a new AnyAppend instance configured for the specified row
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, empty, or longer than 32,767 bytes
     * @see #of(Object)
     */
    public static AnyAppend of(final byte[] rowKey) throws IllegalArgumentException {
        return new AnyAppend(rowKey);
    }

    /**
     * Creates a new AnyAppend instance using a portion of the specified byte array as the row key.
     *
     * <p>This factory method creates an append operation using a subset of a byte array
     * as the row key. This is useful when the row key is part of a larger byte array,
     * allowing you to specify exactly which portion to use without creating a new array.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] data = "prefix:user123:suffix".getBytes();
     * AnyAppend append = AnyAppend.of(data, 7, 7);           // returns a new AnyAppend; row = "user123"
     * append.addColumn("logs", "activity", "login;");        // returns the same AnyAppend (for chaining)
     *
     * AnyAppend.of((byte[]) null, 0, 1);                     // throws IllegalArgumentException ("Row buffer is null")
     * AnyAppend.of(Bytes.toBytes("abc"), 1, 5);              // throws ArrayIndexOutOfBoundsException (offset+length > 3)
     * AnyAppend.of(Bytes.toBytes("abc"), -1, 2);             // throws ArrayIndexOutOfBoundsException (negative offset)
     * }</pre>
     *
     * @param rowKey the source byte array containing the row key
     * @param rowOffset the starting position within the byte array (0-based)
     * @param rowLength the number of bytes to use for the row key
     * @return a new AnyAppend instance configured for the specified row key portion
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, or {@code rowLength} is zero or exceeds 32,767 bytes
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the end of {@code rowKey}
     * @see #of(byte[])
     */
    public static AnyAppend of(final byte[] rowKey, final int rowOffset, final int rowLength)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException {
        return new AnyAppend(rowKey, rowOffset, rowLength);
    }

    /**
     * Creates a new AnyAppend instance using a portion of the row key object's byte representation.
     *
     * <p>Mirrors {@link AnyGet#of(Object, int, int)} / {@link AnyPut#of(Object, int, int)} /
     * {@link AnyDelete#of(Object, int, int)}: the row key is first converted to bytes via
     * {@link HBaseExecutor}, then the {@code [rowOffset, rowOffset + rowLength)}
     * slice of those bytes is used as the row key. This is useful for composite or fixed-width
     * row-key schemes.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyAppend append = AnyAppend.of("prefix:user123:suffix", 7, 7);   // returns a new AnyAppend; row = "user123"
     * append.addColumn("logs", "activity", "login;");                   // returns the same AnyAppend (for chaining)
     *
     * AnyAppend.of((Object) null, 0, 1);      // throws IllegalArgumentException ("Row buffer is null")
     * AnyAppend.of("abc", 1, 5);              // throws ArrayIndexOutOfBoundsException (offset+length > 3)
     * }</pre>
     *
     * @param rowKey the row key object whose byte representation will be sliced
     * @param rowOffset the starting position within the converted row-key bytes (0-based)
     * @param rowLength the number of bytes to use for the row key
     * @return a new AnyAppend instance configured for the specified row key portion
     * @throws IllegalArgumentException if {@code rowKey} converts to {@code null} or is an HBase operation or {@code Any*}
     *         wrapper (bare or held by a present value wrapper), or {@code rowLength} is zero or exceeds 32,767 bytes
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the converted row bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(byte[], int, int)
     */
    public static AnyAppend of(final Object rowKey, final int rowOffset, final int rowLength)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException, RuntimeException {
        return new AnyAppend(rowKey, rowOffset, rowLength);
    }

    /**
     * Creates a new AnyAppend instance with pre-configured data and timestamp.
     *
     * <p>This advanced factory method creates an append operation with a specific timestamp
     * and pre-built family map containing the data to append. This is typically used for
     * bulk operations or when reconstructing append operations from existing data structures.
     * The family map contains column families as keys and lists of cells as values. The map
     * is retained by reference, and its existing cells retain their own timestamps.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long ts = System.currentTimeMillis();
     * NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
     * AnyAppend append = AnyAppend.of(Bytes.toBytes("user123"), ts, familyMap);
     * // returns a new AnyAppend; row = "user123", timestamp = ts
     *
     * AnyAppend.of(Bytes.toBytes("k"), ts, null);            // throws IllegalArgumentException (familyMap is null)
     * AnyAppend.of(new byte[0], ts, familyMap);              // throws IllegalArgumentException (empty row key)
     * }</pre>
     *
     * @param rowKey the row key as a byte array; must not be {@code null} or empty
     * @param timestamp the non-negative default timestamp for new cells. Existing cells keep their own timestamps.
     * @param familyMap a map of column family names to lists of cells to append; retained by reference. Order it by
     *                  {@code Bytes.BYTES_COMPARATOR}, as HBase's own family maps are: with a naturally ordered map (a plain
     *                  {@code new TreeMap<>()}) every later {@code has} and {@code get} call throws {@link ClassCastException},
     *                  and so does every {@code addColumn} and {@code add} call that passes HBase's own argument checks (a null
     *                  family, for example, is still an {@code IllegalArgumentException})
     * @return a new AnyAppend instance configured with the specified data
     * @throws IllegalArgumentException if the timestamp is negative, a family key is null, empty or longer than 127 bytes,
     *         {@code rowKey} or {@code familyMap} is {@code null}, or {@code rowKey} is empty or longer than
     *         32,767 bytes
     * @see #of(Object)
     * @see org.apache.hadoop.hbase.Cell
     */
    public static AnyAppend of(final byte[] rowKey, final long timestamp, final NavigableMap<byte[], List<Cell>> familyMap) throws IllegalArgumentException {
        return new AnyAppend(rowKey, timestamp, familyMap);
    }

    /**
     * Creates a new AnyAppend instance by copying an existing HBase Append operation.
     *
     * <p>Copies the timestamp, attributes, priority, {@link Durability}, time range and return-results flag.
     * The copy has independent attribute and family maps and a new list of cells per family.
     * The underlying row bytes, family keys, attribute values and {@link Cell} objects are shared.
     * Treat those objects as immutable when using both mutations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Append existingAppend = new Append(Bytes.toBytes("user123"));
     * existingAppend.addColumn(Bytes.toBytes("logs"), Bytes.toBytes("activity"),
     *                          Bytes.toBytes("login;"));
     *
     * AnyAppend append = AnyAppend.of(existingAppend);       // returns a new AnyAppend wrapping a fresh copy
     * assert append.val() != existingAppend;                 // true: the wrapped Append is a distinct copy
     * append.addColumn("logs", "activity", "logout;");       // returns the same AnyAppend; does not mutate existingAppend
     *
     * AnyAppend.of((Append) null);                           // throws IllegalArgumentException
     * }</pre>
     *
     * @param appendToCopy the existing HBase {@link Append} to copy; must not be {@code null}
     * @return a new AnyAppend instance backed by a fresh Append copied from {@code appendToCopy}
     * @throws IllegalArgumentException if {@code appendToCopy} or its durability is {@code null}
     * @throws NullPointerException if {@code appendToCopy}'s family cell map is {@code null} (see {@code Mutation.setFamilyCellMap}) or
     *         contains a null cell list, or it carries an attribute with a {@code null} name
     * @see org.apache.hadoop.hbase.client.Append
     */
    public static AnyAppend of(final Append appendToCopy) throws IllegalArgumentException, NullPointerException {
        return new AnyAppend(appendToCopy);
    }

    /**
     * Returns the underlying HBase Append object for direct access to native HBase operations.
     *
     * <p>This method provides access to the wrapped HBase Append instance, allowing for advanced
     * operations not directly exposed by the AnyAppend fluent API. Use this method when you need
     * to access HBase-specific functionality or when integrating with existing HBase code.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyAppend anyAppend = AnyAppend.of("user123")
     *                                .addColumn("logs", "activity", "login;");
     * Append hbaseAppend = anyAppend.val();                  // returns the wrapped Append; row = "user123"
     * table.append(hbaseAppend);                             // use with the native HBase API
     *
     * assert anyAppend.val() == anyAppend.val();             // true: always returns the same wrapped instance
     * }</pre>
     *
     * @return the underlying HBase Append object
     * @see Append
     */
    public Append val() {
        return append();
    }

    // Covariant overrides for fluent setters inherited from package-private AnyOperationWithAttributes / AnyMutation.
    // Chaining already worked without them (javac synthesises public bridge methods on this public subclass); declaring
    // them gives these setters public, non-erased return types of this class for Javadoc, IDEs and reflection, without
    // relying on compiler-synthesised bridges. Binary compatible: bridges with the old erased descriptors are still emitted.

    @Override
    public AnyAppend setAttribute(final String name, final Object value) throws IllegalArgumentException, RuntimeException {
        return super.setAttribute(name, value);
    }

    @Override
    public AnyAppend setId(final String id) throws IllegalArgumentException {
        return super.setId(id);
    }

    @Override
    public AnyAppend setPriority(final int priority) {
        return super.setPriority(priority);
    }

    @Override
    public AnyAppend setDurability(final Durability durability) throws IllegalArgumentException {
        return super.setDurability(durability);
    }

    @Override
    public AnyAppend setTimestamp(final long timestamp) throws IllegalArgumentException {
        return super.setTimestamp(timestamp);
    }

    @Override
    public AnyAppend setClusterIds(final List<UUID> clusterIds) throws IllegalArgumentException, NullPointerException {
        return super.setClusterIds(clusterIds);
    }

    @Override
    public AnyAppend setCellVisibility(final CellVisibility expression) throws IllegalArgumentException, NullPointerException {
        return super.setCellVisibility(expression);
    }

    @Override
    public AnyAppend setACL(final String user, final Permission perms) throws IllegalArgumentException {
        return super.setACL(user, perms);
    }

    @Override
    public AnyAppend setACL(final Map<String, Permission> perms) throws IllegalArgumentException, NullPointerException {
        return super.setACL(perms);
    }

    @Override
    public AnyAppend setTTL(final long ttl) throws UnsupportedOperationException {
        return super.setTTL(ttl);
    }

    /**
     * Sets the TimeRange used by the Get that HBase performs before the append. Because the
     * server reads the existing cell value (or the lack of one) before concatenating, restricting
     * the read to a specific time range lets you target time-partitioned cells.
     * <p>
     * <strong>Caution:</strong> if the time range does not cover the latest cells the server will
     * append against an older version, effectively rewriting it rather than the current value.
     * </p>
     * <p>
     * The range is half-open: {@code [minStamp, maxStamp)} — {@code minStamp} is inclusive and
     * {@code maxStamp} is exclusive.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Append into the cell version recorded during the current hour
     * long hourStart = System.currentTimeMillis() / 3600000 * 3600000;
     * long hourEnd = hourStart + 3600000;
     * AnyAppend append = AnyAppend.of("hourly_log")
     *                             .setTimeRange(hourStart, hourEnd)   // returns the same AnyAppend; range = [hourStart, hourEnd)
     *                             .addColumn("logs", "events", "evt;");
     *
     * AnyAppend.of("k").setTimeRange(-1L, 10L);              // throws IllegalArgumentException (negative minStamp)
     * AnyAppend.of("k").setTimeRange(200L, 100L);            // throws IllegalArgumentException (maxStamp < minStamp)
     * }</pre>
     *
     * @param minStamp minimum timestamp value, inclusive
     * @param maxStamp maximum timestamp value, exclusive
     * @return this AnyAppend instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code minStamp} or {@code maxStamp} is negative or if
     *         {@code maxStamp < minStamp}
     * @see #getTimeRange()
     * @see org.apache.hadoop.hbase.io.TimeRange
     */
    public AnyAppend setTimeRange(final long minStamp, final long maxStamp) throws IllegalArgumentException {
        append().setTimeRange(minStamp, maxStamp);

        return this;
    }

    /**
     * Returns the time range used by the pre-append read for this append operation.
     *
     * <p>The time range specifies the minimum and maximum timestamps for cells considered
     * by the {@code Get} that HBase performs before concatenating the new bytes. If no time
     * range has been set, this method returns the underlying {@link Append}'s default
     * {@link TimeRange} (covering all timestamps).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyAppend append = AnyAppend.of("user123");
     * append.getTimeRange().getMin();                        // returns 0 (default: covers all timestamps)
     * append.getTimeRange().getMax();                        // returns Long.MAX_VALUE
     *
     * append.setTimeRange(100L, 200L);
     * TimeRange range = append.getTimeRange();               // returns the configured TimeRange; never null
     * range.getMin();                                        // returns 100
     * range.getMax();                                        // returns 200
     * }</pre>
     *
     * @return the configured {@link TimeRange}, or the default {@link TimeRange} if no specific
     *         range is set; never {@code null}
     * @see #setTimeRange(long, long)
     * @see org.apache.hadoop.hbase.io.TimeRange
     */
    public TimeRange getTimeRange() {
        return append().getTimeRange();
    }

    /**
     * Sets whether to return results after the append operation.
     *
     * <p>By default, HBase Append operations return the updated values. However, in high-throughput
     * scenarios where the results are not needed, you can disable result return for better
     * performance. This is particularly useful for log aggregation where you only care about the
     * operation's success and not the resulting concatenated value.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Disable result return for better performance
     * AnyAppend highThroughput = AnyAppend.of("log_key")
     *                                     .addColumn("logs", "events", "evt;")
     *                                     .setReturnResults(false);   // returns the same AnyAppend; isReturnResults() now false
     *
     * // Enable result return to inspect the concatenated value
     * Object someData = "v;";
     * AnyAppend withResults = AnyAppend.of("important_key")
     *                                  .addColumn("data", "value", someData)
     *                                  .setReturnResults(true);       // returns the same AnyAppend; isReturnResults() now true
     * }</pre>
     *
     * @param returnResults {@code true} to return the post-append values (HBase's historical
     *                      default for {@link Append}); {@code false} to skip the response
     *                      payload and improve throughput
     * @return this AnyAppend instance, to allow fluent method chaining
     * @see #isReturnResults()
     */
    public AnyAppend setReturnResults(final boolean returnResults) {
        append().setReturnResults(returnResults);

        return this;
    }

    /**
     * Returns whether this append operation is configured to return results.
     *
     * <p>This method returns {@code true} if the append operation is set to return the updated values
     * after the operation. If false, the operation will not return results, optimizing performance
     * for scenarios where results are not needed.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyAppend append = AnyAppend.of("user123")
     *                             .addColumn("logs", "activity", "login;")
     *                             .setReturnResults(false);
     * boolean returnsResults = append.isReturnResults();    // returns false
     *
     * AnyAppend fresh = AnyAppend.of("k");
     * fresh.isReturnResults();                              // returns true (default for a new Append)
     * }</pre>
     *
     * @return {@code true} if results will be returned, {@code false} otherwise
     * @throws IllegalArgumentException if the stored return-results attribute is not exactly one byte
     * @see #setReturnResults(boolean)
     */
    public boolean isReturnResults() throws IllegalArgumentException {
        return append().isReturnResults();
    }

    // HBase's deprecated add(family, qualifier, value) is intentionally not wrapped; use addColumn.

    /**
     * Adds the specified column and value to this append operation using byte array identifiers.
     *
     * <p>This method provides direct byte array access for appending data to a specific column.
     * The value will be atomically concatenated to the existing cell value at the server side.
     * This is more efficient than the String version when you already have the data in byte
     * array format, as it avoids conversion overhead.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] familyBytes = Bytes.toBytes("logs");
     * byte[] qualifierBytes = Bytes.toBytes("activity");
     * byte[] valueBytes = Bytes.toBytes("login_event");
     *
     * AnyAppend append = AnyAppend.of("user123")
     *                             .addColumn(familyBytes, qualifierBytes, valueBytes);   // returns the same AnyAppend; queues the cell
     *
     * append.addColumn(familyBytes, (byte[]) null, valueBytes);       // ok: null qualifier means empty qualifier
     * append.addColumn(familyBytes, qualifierBytes, (byte[]) null);   // ok: null value accepted
     * append.addColumn((byte[]) null, qualifierBytes, valueBytes);    // throws IllegalArgumentException (null family)
     * append.addColumn(new byte[0], qualifierBytes, valueBytes);      // throws IllegalArgumentException (empty family)
     * }</pre>
     *
     * @param family the column family name in bytes
     * @param qualifier the column-qualifier name as a byte array; may be {@code null} to denote an
     *                  empty qualifier
     * @param value the byte array to append to the existing cell value; may be {@code null}
     * @return this AnyAppend instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code family} is null, empty or longer than 127 bytes,
     *         the default timestamp is negative or the cell exceeds HBase's size limit
     * @see #addColumn(String, String, Object)
     */
    public AnyAppend addColumn(final byte[] family, final byte[] qualifier, final byte[] value) throws IllegalArgumentException {
        final Append target = append();
        checkTimestamp(target.getTimestamp());
        target.addColumn(checkFamily(family), qualifier, value);

        return this;
    }

    /**
     * Adds the specified column and value to this append operation using string identifiers.
     *
     * <p>This convenience method allows you to specify the column family, qualifier, and value
     * using strings and objects rather than byte arrays. The method automatically encodes the
     * family and qualifier as UTF-8 and converts the value to raw bytes (see {@link HBaseExecutor})
     * before delegating to the wrapped {@link Append}. The encoded bytes are then concatenated to
     * the end of the cell's existing value on the server — they are <em>not</em> parsed or summed,
     * so this is not a counter operation. Use {@link AnyIncrement} for atomic numeric counters.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyAppend append = AnyAppend.of("user123");
     * append.addColumn("logs", "activity", "login;");         // returns the same AnyAppend (for chaining); queues the cell
     * append.addColumn("audit", "trail", "ACTION:LOGIN;");    // returns the same AnyAppend; second cell queued
     * append.addColumn("settings", "history", "theme=dark;"); // returns the same AnyAppend; three families now present
     *
     * append.addColumn("metrics", "count", 12345);           // ok: non-string value encoded as its text "12345"
     *
     * byte[] chunk = { 1, 2 };
     * append.addColumn("data", "blob", Optional.of(chunk));          // queues the two bytes 1, 2, like the bare array
     * append.addColumn("data", "blob", Optional.of(new byte[0]));    // queues an empty fragment: no bytes are appended
     * }</pre>
     *
     * @param family the column family name, encoded as UTF-8
     * @param qualifier the column-qualifier name, encoded as UTF-8
     * @param value the value whose encoded bytes will be appended (converted to raw bytes;
     *              {@code null}, or a value with no string form such as an empty {@code Optional},
     *              is queued like {@code null}, so no bytes are appended). A {@code byte[]}
     *              or {@code ByteBuffer} held by a value wrapper ({@code Optional.of(bytes)}) is appended as its raw bytes,
     *              like the bare array or buffer: the value is a fragment concatenated onto the cell, not a whole cell, so
     *              the cell escape that {@link AnyPut#addColumn(String, String, Object)} applies to a wrapped {@code byte[]}
     *              (an empty array as {@code "[]"}, the two bytes {@code "[]"} as {@code "[91, 93]"}) is not applied here,
     *              and a wrapped empty array or buffer queues an empty fragment, which appends no bytes.
     *              {@link #has(String, String, Object)} looks for a value in the same raw form
     * @return this AnyAppend instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code family} is null, empty or longer than 127 bytes,
     *         the default timestamp is negative or the cell exceeds HBase's size limit
     * @throws RuntimeException if converting {@code value} to bytes invokes a failing string conversion
     * @see #addColumn(byte[], byte[], byte[])
     * @see AnyIncrement
     */
    public AnyAppend addColumn(final String family, final String qualifier, final Object value) throws IllegalArgumentException, RuntimeException {
        final Append target = append();
        final byte[] familyBytes = checkFamily(toFamilyQualifierBytes(family));
        checkTimestamp(target.getTimestamp());
        // WHY raw, not toValueBytes: its escape of a wrapped byte[] is the form of a WHOLE cell, which the reader of a
        // wrapper-of-byte[] property decodes once. The server concatenates this value onto the existing cell, so the escape
        // corrupted the blob: appending Optional.of(new byte[0]) added the two characters "[]" instead of nothing, and a chunk
        // that happened to be the bytes "[1, 2]" was appended as the text "[91, 49, 44, 32, 50, 93]".
        target.addColumn(familyBytes, toFamilyQualifierBytes(qualifier), toRawBytes(value));

        return this;
    }

    /**
     * Adds a pre-constructed {@link Cell} carrying bytes to concatenate. Useful when an existing
     * cell (for example one read out of an {@link org.apache.hadoop.hbase.CellScanner}) already
     * encodes the value to append; for ordinary use prefer
     * {@link #addColumn(String, String, Object)}.
     *
     * <p>The cell's row key must match this append's row key and its type must be
     * {@link Cell.Type#Put}. Although the wrapped {@link Append#add(Cell)} logs and swallows a
     * row-mismatch error for compatibility, this wrapper validates the row first and throws
     * instead of silently dropping the cell.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] row = Bytes.toBytes("user123");
     * AnyAppend append = AnyAppend.of("user123");
     *
     * Cell cell = new KeyValue(row, Bytes.toBytes("logs"),
     *                          Bytes.toBytes("activity"), Bytes.toBytes("login;"));
     *
     * append.add(cell);                                      // returns the same AnyAppend (for chaining); cell queued
     * }</pre>
     *
     * @param cell the non-null {@link Cell.Type#Put} {@link Cell} to add to this append operation
     * @return this AnyAppend instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code cell} is null, its row does not match this
     *         append's row, its timestamp is negative, its family is null, empty or longer than
     *         127 bytes, or it is not a {@link Cell.Type#Put} cell
     * @see org.apache.hadoop.hbase.Cell
     * @see #addColumn(String, String, Object)
     */
    public AnyAppend add(final Cell cell) throws IllegalArgumentException {
        N.checkArgNotNull(cell, cs.cell);

        final Append append = append();
        N.checkArgument(CellUtil.matchingRows(cell, append.getRow()), "The cell row does not match this append's row");
        checkTimestamp(cell.getTimestamp());
        // Cell.getFamilyLength() returns a signed byte; negative values represent unsigned lengths 128..255 (> Byte.MAX_VALUE).
        if (Byte.toUnsignedInt(cell.getFamilyLength()) > Byte.MAX_VALUE) {
            throw new IllegalArgumentException("Family > " + Byte.MAX_VALUE);
        }
        if (cell.getType() != Cell.Type.Put) {
            throw new IllegalArgumentException("An append requires a Put cell");
        }

        append.add(cell);

        return this;
    }

    /**
     * Sets a custom attribute on this append using a raw byte-array value. This overload bypasses
     * value conversion and stores the supplied array directly on the wrapped HBase {@link Append};
     * a {@code null} value clears the attribute.
     *
     * <p>For a {@code byte[]} argument, this is observationally equivalent to
     * {@link #setAttribute(String, Object)}, but avoids the {@code Object}-overload
     * dispatch path and makes the byte-array intent explicit at the call site.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyAppend append = AnyAppend.of("user123");
     * append.setAttribute("trace_id", Bytes.toBytes("trace-12345"));   // returns the same AnyAppend; getAttribute("trace_id") -> "trace-12345" bytes
     * append.setAttribute("priority", Bytes.toBytes("high"));          // returns the same AnyAppend; attribute stored
     *
     * append.setAttribute("trace_id", (byte[]) null);       // returns the same AnyAppend; clears the "trace_id" attribute
     * }</pre>
     *
     * @param name the attribute name; must not be {@code null}
     * @param value the attribute value as a raw byte array; may be {@code null} to clear it
     * @return this AnyAppend instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code name} is {@code null}
     * @see #getAttribute(String)
     * @see #setAttribute(String, Object)
     */
    @Override
    public AnyAppend setAttribute(final String name, final byte[] value) throws IllegalArgumentException {
        return super.setAttribute(name, value);
    }

    /**
     * Returns the hash code value for this AnyAppend instance.
     *
     * <p>The hash code is based on the underlying HBase Append object and is consistent
     * with the {@link #equals(Object)} method.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyAppend a = AnyAppend.of("rowKey").addColumn("cf", "qualifier", "v");
     * assert a.hashCode() == a.hashCode();   // true (stable; delegates to the wrapped HBase Append)
     *
     * // equals/hashCode are identity-based on the wrapped Append, so two distinct instances
     * // built the same way are not equal and need not share a hash code:
     * AnyAppend b = AnyAppend.of("rowKey").addColumn("cf", "qualifier", "v");
     * a.equals(b);                    // returns false
     * }</pre>
     *
     * @return the hash code value for this AnyAppend
     * @see #equals(Object)
     */
    @Override
    public int hashCode() {
        return append().hashCode();
    }

    /**
     * Compares this AnyAppend instance with another object for equality.
     *
     * <p>The comparison is delegated to the underlying HBase {@link Append#equals(Object)}, which is
     * identity-based: two separately constructed AnyAppend instances are not equal even when they
     * wrap Appends with the same row key and identical columns. In practice {@code equals} returns
     * {@code true} only for the same instance (or instances backed by the same {@link Append}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyAppend a = AnyAppend.of("rowKey").addColumn("cf", "qualifier", "v");
     * a.equals(a);                    // returns true (same instance)
     *
     * // Two separately built appends are NOT equal, even with identical row and columns:
     * AnyAppend b = AnyAppend.of("rowKey").addColumn("cf", "qualifier", "v");
     * a.equals(b);                    // returns false
     *
     * a.equals(null);                 // returns false
     * a.equals("not an AnyAppend");   // returns false
     * }</pre>
     *
     * @param obj the object to compare with
     * @return {@code true} if the specified object is an {@code AnyAppend} whose underlying {@link Append}
     *         is equal to this one's, {@code false} otherwise
     * @see #hashCode()
     */
    @SuppressFBWarnings
    @Override
    public boolean equals(final Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj instanceof final AnyAppend other) {
            return append().equals(other.append());
        }

        return false;
    }

    /**
     * Returns a string representation of this AnyAppend instance.
     *
     * <p>The string representation is delegated to the underlying HBase Append object
     * and includes information about the row key, column families, qualifiers,
     * and other configuration settings.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyAppend a = AnyAppend.of("rowKey").addColumn("cf", "qualifier", "v");
     * String s = a.toString();        // delegates to Append.toString(); never null
     * s.contains("rowKey");           // returns true (the row key appears in the description)
     * }</pre>
     *
     * @return a string representation of the append operation
     * @throws NullPointerException if the wrapped append has a null family cell map, a null cell list or a null cell that falls within
     *         the column-description limit
     * @throws IllegalArgumentException if the stored TTL attribute is shorter than eight bytes
     */
    @Override
    public String toString() throws NullPointerException, IllegalArgumentException {
        return append().toString();
    }
}
