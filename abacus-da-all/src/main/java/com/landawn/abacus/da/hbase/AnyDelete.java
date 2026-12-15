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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.UUID;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.CellVisibility;

import com.landawn.abacus.annotation.SuppressFBWarnings;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.util.N;

/**
 * A fluent builder wrapper for HBase {@link Delete} operations that simplifies data removal
 * by providing automatic type conversion, row key handling, and comprehensive deletion strategies.
 * This class eliminates the complexity of manual byte array conversions and provides both
 * fine-grained column deletion and bulk family deletion capabilities.
 *
 * <p>AnyDelete supports multiple deletion patterns:
 * <ul>
 * <li><strong>Row Deletion</strong>: Complete row removal with timestamp control</li>
 * <li><strong>Family Deletion</strong>: Remove entire column families or specific versions</li>
 * <li><strong>Column Deletion</strong>: Remove specific columns or all versions of columns</li>
 * <li><strong>Version Control</strong>: Target specific timestamps or version ranges</li>
 * <li><strong>Batch Operations</strong>: Efficient handling of multiple delete operations</li>
 * </ul>
 *
 * <h2>Usage Examples</h2>
 *
 * <h3>Basic Row and Column Deletion</h3>
 * <pre>{@code
 * // Delete entire row
 * AnyDelete deleteRow = AnyDelete.of("user123");
 * 
 * // Delete specific column
 * AnyDelete deleteColumn = AnyDelete.of("user123")
 *                                   .addColumn("info", "email");
 * 
 * // Delete all versions of a column
 * AnyDelete deleteAllVersions = AnyDelete.of("user123")
 *                                        .addColumns("info", "name");
 *
 * // Delete entire column family
 * AnyDelete deleteFamily = AnyDelete.of("user123")
 *                                   .addFamily("preferences");
 * }</pre>
 *
 * <h3>Timestamp and Version Control</h3>
 * <pre>{@code
 * // Delete row up to specific timestamp
 * AnyDelete timestampDelete = AnyDelete.of("user123", System.currentTimeMillis());
 *
 * // Delete column versions up to timestamp
 * AnyDelete columnVersionDelete = AnyDelete.of("user123")
 *                                          .addColumns("info", "name", timestamp);
 *
 * // Delete family versions up to timestamp
 * AnyDelete familyVersionDelete = AnyDelete.of("user123")
 *                                          .addFamily("activity", timestamp);
 *
 * // Delete specific version only
 * AnyDelete exactVersionDelete = AnyDelete.of("user123")
 *                                         .addFamilyVersion("info", exactTimestamp);
 * }</pre>
 *
 * <h3>Partial Row Key Operations</h3>
 * <pre>{@code
 * // Delete using row key slice
 * AnyDelete partialKeyDelete = AnyDelete.of("user123_profile", 0, 7) // "user123"
 *                                       .addFamily("info");
 *
 * // Delete with pre-built family map
 * NavigableMap<byte[], List<Cell>> familyMap = buildFamilyMap();
 * AnyDelete complexDelete = AnyDelete.of("user123", timestamp, familyMap);
 * }</pre>
 *
 * <h3>Key Features:</h3>
 * <ul>
 * <li><strong>Type Conversion</strong>: Automatic conversion of row keys from Java objects to byte arrays</li>
 * <li><strong>Fluent API</strong>: Chainable method calls for readable delete operation construction</li>
 * <li><strong>Version Control</strong>: Precise control over which versions to delete</li>
 * <li><strong>Granular Deletion</strong>: From single columns to entire rows</li>
 * <li><strong>Timestamp Management</strong>: Support for time-based deletion strategies</li>
 * <li><strong>Performance Optimization</strong>: Efficient batch deletion capabilities</li>
 * <li><strong>Per-row atomicity</strong>: Each delete is atomic at the single-row level</li>
 * </ul>
 *
 * <h3>Deletion Strategies:</h3>
 * <ul>
 * <li><strong>{@link #addColumn(String, String)}</strong>: deletes a single version of a column.
 *     When no explicit timestamp is supplied (not to this call, the factory, or
 *     {@link #setTimestamp(long)}), the
 *     delete uses {@code LATEST_TIMESTAMP}, which triggers a server-side get to resolve the latest
 *     version's stamp before writing the tombstone (expensive).</li>
 * <li><strong>{@link #addColumns(String, String)}</strong>: deletes all versions of a column up
 *     to {@code LATEST_TIMESTAMP} (or the supplied timestamp). No server-side get is required.</li>
 * <li><strong>{@link #addFamily(String)}</strong>: deletes all versions of all columns in the
 *     family up to {@code LATEST_TIMESTAMP} (or the supplied timestamp).</li>
 * <li><strong>{@link #addFamilyVersion(String, long)}</strong>: deletes all columns in the family
 *     stamped with exactly the supplied timestamp.</li>
 * </ul>
 *
 * <h3>Performance Considerations:</h3>
 * <ul>
 * <li><strong>Batch Operations</strong>: Use collection-based operations for multiple deletes</li>
 * <li><strong>Version Strategy</strong>: {@code addColumn()} is expensive due to server-side get operation</li>
 * <li><strong>Timestamp Precision</strong>: Use specific timestamps when possible to avoid unnecessary scanning</li>
 * <li><strong>Family vs Column</strong>: Family deletion is more efficient than individual column deletion</li>
 * <li><strong>Row Key Design</strong>: Optimize row keys for efficient deletion patterns</li>
 * </ul>
 *
 * <h3>HBase Delete Semantics:</h3>
 * <ul>
 * <li><strong>Tombstones</strong>: Deletes create tombstone markers, actual cleanup happens during compaction</li>
 * <li><strong>Version Ordering</strong>: Newer versions mask older versions during reads</li>
 * <li><strong>TTL Integration</strong>: Works with Time-To-Live settings for automatic cleanup</li>
 * <li><strong>Consistency</strong>: Deletes are immediately consistent within a single row</li>
 * </ul>
 *
 * @see Delete
 * @see AnyPut
 * @see HBaseExecutor
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API Documentation</a>
 */
public final class AnyDelete extends AnyMutation<AnyDelete> {

    /**
     * Constructs a new AnyDelete instance for the specified row key.
     *
     * <p>The row key is automatically converted to its byte array representation via
     * {@link HBaseExecutor#toRowKeyBytes(Object)}. If no further {@code addFamily}/{@code addColumn}
     * calls are made, executing this delete will remove every version of every column in every
     * family of the row (using {@code HConstants.LATEST_TIMESTAMP} as the upper bound). Cells
     * whose timestamp is in the future relative to the server clock are not affected.</p>
     *
     * @param rowKey the row key object to delete, automatically converted to bytes
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an empty value wrapper (which converts to no bytes), or an HBase
     *         operation or {@code Any*} wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}), or its byte representation is empty or
     *         exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyDelete(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        super(new Delete(toNonNullRowKeyBytes(rowKey)));
    }

    /**
     * Constructs a new AnyDelete instance with a configured timestamp.
     *
     * <p>Without further {@code addFamily}/{@code addColumn} calls, executing this delete will
     * remove every version of every column in every family of the row whose stamp is less than
     * or equal to {@code timestamp}. Calls to {@code addColumns(family, qualifier)} or
     * {@code addFamily(family)} that omit a timestamp reuse it as an inclusive upper bound;
     * {@code addColumn(family, qualifier)} reuses it as the exact version timestamp.</p>
     *
     * @param rowKey the row key object to delete, automatically converted to bytes
     * @param timestamp the maximum timestamp for versions to delete (inclusive)
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an empty value wrapper (which converts to no bytes), or an HBase
     *         operation or {@code Any*} wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}), or its byte representation is empty or
     *         exceeds 32,767 bytes, or {@code timestamp} is negative
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyDelete(final Object rowKey, final long timestamp) throws IllegalArgumentException, RuntimeException {
        super(new Delete(toNonNullRowKeyBytes(rowKey), timestamp));
    }

    /**
     * Constructs a new AnyDelete instance using a subset of the row key.
     * Enables deletion operations on composite or structured row keys.
     *
     * @param rowKey the row key object whose byte representation will be sliced
     * @param rowOffset the starting position (0-based) within the row key bytes
     * @param rowLength the number of bytes to use from the row key, starting at offset
     * @throws IllegalArgumentException if {@code rowKey} converts to {@code null} or is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}), or {@code rowLength} is zero or exceeds 32,767 bytes
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the converted row bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyDelete(final Object rowKey, final int rowOffset, final int rowLength)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException, RuntimeException {
        super(createSlicedDelete(rowKey, rowOffset, rowLength));
    }

    /**
     * Constructs a new AnyDelete instance using a subset of the row key with timestamp control.
     * Combines partial row key extraction with timestamp-based version control.
     *
     * @param rowKey the row key object whose byte representation will be sliced
     * @param rowOffset the starting position (0-based) within the row key bytes
     * @param rowLength the number of bytes to use from the row key, starting at offset
     * @param timestamp the maximum timestamp for versions to delete (inclusive)
     * @throws IllegalArgumentException if {@code rowKey} converts to {@code null} or is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}), {@code rowLength} is zero or exceeds 32,767 bytes,
     *         or {@code timestamp} is negative
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the converted row bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyDelete(final Object rowKey, final int rowOffset, final int rowLength, final long timestamp)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException, RuntimeException {
        super(createSlicedDelete(rowKey, rowOffset, rowLength, timestamp));
    }

    // A valid slice of a ByteBuffer row key copies only rowLength bytes (see slicedByteBufferRowOrNull); otherwise the row key
    // is converted with toRowKeyBytes and that copy is sliced.
    private static Delete createSlicedDelete(final Object rowKey, final int rowOffset, final int rowLength) {
        final byte[] slice = slicedByteBufferRowOrNull(rowKey, rowOffset, rowLength);

        return slice != null ? new Delete(slice, 0, rowLength) : new Delete(toRowKeyBytes(rowKey), rowOffset, rowLength);
    }

    private static Delete createSlicedDelete(final Object rowKey, final int rowOffset, final int rowLength, final long timestamp) {
        final byte[] slice = slicedByteBufferRowOrNull(rowKey, rowOffset, rowLength);

        return slice != null ? new Delete(slice, 0, rowLength, timestamp) : new Delete(toRowKeyBytes(rowKey), rowOffset, rowLength, timestamp);
    }

    /**
     * Constructs a new AnyDelete instance with a pre-populated family map.
     * Used for reconstructing delete operations from existing data structures. The map is retained
     * by reference, and its existing cells keep their own timestamps.
     *
     * @param rowKey the row key object for the delete operation
     * @param timestamp the default timestamp for subsequently added columns/families; unlike the
     *                  other constructors, a negative value is not rejected here, but the
     *                  no-timestamp {@code addFamily}, {@code addColumn} and {@code addColumns}
     *                  overloads then throw {@code IllegalArgumentException}
     * @param familyMap a pre-populated NavigableMap of column families to their respective Cell lists, ordered by
     *                  {@code Bytes.BYTES_COMPARATOR} (with a naturally ordered map, every later {@code has} and {@code get}
     *                  call throws {@link ClassCastException}, and so does every {@code add*} call that passes HBase's own
     *                  argument checks: a negative timestamp, for example, is still an {@code IllegalArgumentException})
     * @throws IllegalArgumentException if {@code rowKey} or {@code familyMap} is {@code null}, or {@code rowKey} is an empty value wrapper (which
     *         converts to no bytes), an HBase operation or {@code Any*} wrapper, bare or held by a present value wrapper
     *         (see {@link HBaseExecutor#toRowKeyBytes(Object)}), or converts to an empty byte array or one longer than 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyDelete(final Object rowKey, final long timestamp, final NavigableMap<byte[], List<Cell>> familyMap) throws IllegalArgumentException, RuntimeException {
        super(new Delete(checkRowLength(toNonNullRowKeyBytes(rowKey)), timestamp, N.checkArgNotNull(familyMap, cs.familyMap)));
    }

    /**
     * Constructs a new AnyDelete instance by copying an existing Delete object.
     *
     * <p>Delegates to {@link Delete#Delete(Delete)}, which copies the row, timestamp, attributes,
     * priority, and the family-to-cells map structure (the map and per-family {@code List<Cell>}
     * are new collections, but the {@link Cell} instances themselves are shared with the source).
     * Subsequent {@code addColumn}/{@code addFamily} calls on the wrapper do not affect the source
     * delete. The {@link org.apache.hadoop.hbase.client.Durability Durability} is <em>not</em>
     * copied: HBase's copy constructor leaves it at {@code Durability.USE_DEFAULT}.</p>
     *
     * @param deleteToCopy the HBase Delete object to copy
     * @throws IllegalArgumentException if {@code deleteToCopy} is {@code null}
     * @throws NullPointerException if {@code deleteToCopy}'s family cell map is {@code null} (see {@code Mutation.setFamilyCellMap}) or
     *         contains a null cell list, or it carries an attribute with a {@code null} name
     */
    AnyDelete(final Delete deleteToCopy) throws IllegalArgumentException, NullPointerException {
        super(new Delete(N.checkArgNotNull(deleteToCopy, cs.deleteToCopy)));
    }

    private Delete delete() {
        return (Delete) op;
    }

    /**
     * Creates a new AnyDelete instance for the specified row key.
     *
     * <p>This is the primary factory method for creating delete operations. The entire row
     * and all its column families will be deleted unless specific columns are added using
     * the add methods. The row key is automatically converted to the appropriate byte array format.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyDelete delete = AnyDelete.of("user123");   // returns an AnyDelete wrapping a Delete for row "user123"
     * byte[] row = delete.getRow();                 // row equals Bytes.toBytes("user123")
     *
     * // A byte[] row key is used as-is (no string conversion)
     * AnyDelete byKey = AnyDelete.of(new byte[] {1, 2, 3});   // returns AnyDelete for the 3-byte row
     *
     * // Edge: a null row key throws IllegalArgumentException
     * AnyDelete.of((Object) null);                  // throws IllegalArgumentException
     *
     * // Edge: an empty byte[] row key throws IllegalArgumentException ("Row length is 0")
     * AnyDelete.of(new byte[0]);                     // throws IllegalArgumentException
     *
     * // Edge: an empty value wrapper has no byte representation and is rejected like null
     * AnyDelete.of(Optional.empty());                // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key object to delete, automatically converted to bytes
     * @return a new AnyDelete instance configured for the specified row
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an empty value wrapper (which converts to no bytes), or an HBase
     *         operation or {@code Any*} wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}), or its byte representation is empty or
     *         exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object, long)
     * @see #addColumn(String, String)
     * @see #addFamily(String)
     */
    public static AnyDelete of(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        return new AnyDelete(rowKey);
    }

    /**
     * Creates a new AnyDelete instance for the specified row key with timestamp-based version control.
     *
     * <p>This factory method creates a delete operation that targets all data in the specified row
     * with timestamps less than or equal to the specified timestamp. This provides precise control
     * over which versions of data are deleted, enabling time-based data retention and cleanup strategies.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Delete all data older than 24 hours
     * long oneDayAgo = System.currentTimeMillis() - (24 * 60 * 60 * 1000);
     * AnyDelete oldDataDelete = AnyDelete.of("user123", oneDayAgo);   // returns AnyDelete; getTimestamp() == oneDayAgo
     *
     * AnyDelete d = AnyDelete.of("user123", 1_700_000_000_000L);
     * long ts = d.getTimestamp();                                     // ts == 1_700_000_000_000L
     *
     * // Edge: a negative timestamp throws IllegalArgumentException ("Timestamp cannot be negative")
     * AnyDelete.of("user123", -1L);                                   // throws IllegalArgumentException
     *
     * // Edge: a null row key throws IllegalArgumentException
     * AnyDelete.of((Object) null, oneDayAgo);                         // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key object to delete, automatically converted to bytes
     * @param timestamp the maximum timestamp for row/family/all-version deletes (inclusive); also
     *                  reused as the exact version timestamp by no-timestamp {@code addColumn} and
     *                  as an inclusive upper bound by no-timestamp {@code addColumns}/{@code addFamily}
     * @return a new AnyDelete instance configured for timestamp-based deletion
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an empty value wrapper (which converts to no bytes), or an HBase
     *         operation or {@code Any*} wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}), or its byte representation is empty or
     *         exceeds 32,767 bytes, or {@code timestamp} is negative
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object)
     * @see #addFamily(String, long)
     * @see #addColumn(String, String, long)
     */
    public static AnyDelete of(final Object rowKey, final long timestamp) throws IllegalArgumentException, RuntimeException {
        return new AnyDelete(rowKey, timestamp);
    }

    /**
     * Creates a new AnyDelete instance using a subset of the row key object's byte representation.
     *
     * <p>This factory method enables deletion operations on composite or structured row keys where
     * only a portion of the serialized row key should be used as the actual HBase row key. This is
     * particularly useful for prefix-based row key schemes, fixed-width key formats, or when working
     * with complex key structures that embed multiple identifiers.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Use first 7 bytes of a composite key as row key
     * String compositeKey = "user123_session456_data789";
     * AnyDelete prefixDelete = AnyDelete.of(compositeKey, 0, 7) // "user123"
     *                                   .addFamily("sessions");
     * byte[] row = prefixDelete.getRow();                 // row equals Bytes.toBytes("user123")
     *
     * // Edge: a length that exceeds the available bytes throws ArrayIndexOutOfBoundsException
     * AnyDelete.of("abc", 0, 10);                          // throws ArrayIndexOutOfBoundsException
     *
     * // Edge: a null row key throws IllegalArgumentException ("Row buffer is null")
     * AnyDelete.of((Object) null, 0, 1);                   // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key object whose byte representation will be sliced
     * @param rowOffset the starting position (0-based) within the row key bytes
     * @param rowLength the number of bytes to use from the row key, starting at offset
     * @return a new AnyDelete instance configured with the partial row key
     * @throws IllegalArgumentException if {@code rowKey} converts to {@code null} or is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}), or {@code rowLength} is zero or exceeds 32,767 bytes
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the converted row bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object)
     * @see #of(Object, int, int, long)
     */
    public static AnyDelete of(final Object rowKey, final int rowOffset, final int rowLength)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException, RuntimeException {
        return new AnyDelete(rowKey, rowOffset, rowLength);
    }

    /**
     * Creates a new AnyDelete instance using a subset of the row key with timestamp-based version control.
     *
     * <p>This advanced factory method combines partial row key extraction with timestamp-based version
     * control, providing precise deletion capabilities for complex row key structures and time-partitioned
     * data. The operation will delete all versions of the specified row data with timestamps less than
     * or equal to the specified timestamp.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Delete old sessions using user prefix and timestamp cutoff
     * String sessionKey = "user123_session456_active";
     * long cutoffTime = System.currentTimeMillis() - (7 * 24 * 60 * 60 * 1000);
     * AnyDelete sessionCleanup = AnyDelete.of(sessionKey, 0, 7, cutoffTime)
     *                                     .addFamily("session_data");
     * byte[] row = sessionCleanup.getRow();              // row equals Bytes.toBytes("user123")
     * long ts = sessionCleanup.getTimestamp();           // ts == cutoffTime
     *
     * // Edge: a negative timestamp throws IllegalArgumentException
     * AnyDelete.of("abcdefgh", 0, 3, -1L);               // throws IllegalArgumentException
     *
     * // Edge: a length that exceeds the available bytes throws ArrayIndexOutOfBoundsException
     * AnyDelete.of("abc", 0, 10, cutoffTime);            // throws ArrayIndexOutOfBoundsException
     * }</pre>
     *
     * @param rowKey the row key object whose byte representation will be sliced
     * @param rowOffset the starting position (0-based) within the row key bytes
     * @param rowLength the number of bytes to use from the row key, starting at offset
     * @param timestamp the maximum timestamp for versions to delete (inclusive)
     * @return a new AnyDelete instance configured with partial row key and timestamp control
     * @throws IllegalArgumentException if {@code rowKey} converts to {@code null} or is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper (see {@link HBaseExecutor#toRowKeyBytes(Object)}), {@code rowLength} is zero or exceeds 32,767 bytes,
     *         or {@code timestamp} is negative
     * @throws NegativeArraySizeException if {@code rowLength} is negative
     * @throws ArrayIndexOutOfBoundsException if {@code rowOffset} is negative or the selected slice extends beyond the converted row bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object, int, int)
     * @see #of(Object, long)
     */
    public static AnyDelete of(final Object rowKey, final int rowOffset, final int rowLength, final long timestamp)
            throws IllegalArgumentException, NegativeArraySizeException, ArrayIndexOutOfBoundsException, RuntimeException {
        return new AnyDelete(rowKey, rowOffset, rowLength, timestamp);
    }

    /**
     * Creates a new AnyDelete instance with a pre-populated family map and timestamp control.
     *
     * <p>This advanced factory method is designed for scenarios where you need to reconstruct delete
     * operations from existing data structures or when implementing custom deletion logic that requires
     * precise control over the delete markers. The family map contains the specific cells to be deleted,
     * organized by column families, with the timestamp providing version control. The map is retained
     * by reference (not copied), and its existing cells keep their own timestamps.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * NavigableMap<byte[], List<Cell>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
     * long operationTimestamp = System.currentTimeMillis();
     * AnyDelete complexDelete = AnyDelete.of("complex_row", operationTimestamp, familyMap);
     * byte[] row = complexDelete.getRow();            // row equals Bytes.toBytes("complex_row")
     * long ts = complexDelete.getTimestamp();         // ts == operationTimestamp
     *
     * // Edge: a null familyMap throws IllegalArgumentException
     * AnyDelete.of("complex_row", operationTimestamp, null);   // throws IllegalArgumentException
     *
     * // Edge: a null row key throws IllegalArgumentException
     * AnyDelete.of((Object) null, operationTimestamp, familyMap);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key object for the delete operation, automatically converted to bytes
     * @param timestamp the default timestamp for subsequently added columns/families; unlike the
     *                  other factories, a negative value is not rejected here, but the no-timestamp
     *                  {@code addFamily}, {@code addColumn} and {@code addColumns} overloads then
     *                  throw {@code IllegalArgumentException}
     * @param familyMap a pre-populated NavigableMap of column families to their respective Cell lists;
     *                  retained by reference. Order it by {@code Bytes.BYTES_COMPARATOR}, as HBase's own family
     *                  maps are: with a naturally ordered map (a plain {@code new TreeMap<>()}) every later
     *                  {@code has} and {@code get} call throws {@link ClassCastException}, and so does every {@code add*}
     *                  call that passes HBase's own argument checks (a negative timestamp, for example, is still an
     *                  {@code IllegalArgumentException})
     * @return a new AnyDelete instance with the specified configuration
     * @throws IllegalArgumentException if {@code rowKey} or {@code familyMap} is {@code null}, or {@code rowKey} is an empty value wrapper (which
     *         converts to no bytes), an HBase operation or {@code Any*} wrapper, bare or held by a present value wrapper
     *         (see {@link HBaseExecutor#toRowKeyBytes(Object)}), or converts to an empty byte array or one longer than 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     * @see #of(Object)
     * @see #of(Delete)
     * @see NavigableMap
     * @see Cell
     */
    public static AnyDelete of(final Object rowKey, final long timestamp, final NavigableMap<byte[], List<Cell>> familyMap)
            throws IllegalArgumentException, RuntimeException {
        return new AnyDelete(rowKey, timestamp, familyMap);
    }

    /**
     * Creates a new AnyDelete instance by copying an existing HBase Delete object.
     *
     * <p>This factory method delegates to {@link Delete#Delete(Delete)} to create a copy of the
     * provided HBase Delete operation. The copy holds the same row, timestamp, and the same set
     * of {@link Cell} instances in new collections, so further {@code addColumn}/{@code addFamily}
     * calls on the returned wrapper do not mutate the source. (Note: the {@code Cell} instances
     * themselves are shared by reference.) Attributes (including the TTL, cluster ids, ACL and
     * cell visibility) and the priority are copied as well, but the
     * {@link org.apache.hadoop.hbase.client.Durability Durability} is not: HBase's copy
     * constructor leaves it at {@code Durability.USE_DEFAULT}, so re-apply
     * {@link #setDurability(org.apache.hadoop.hbase.client.Durability) setDurability} on the copy
     * when the source used a non-default level. This is useful when you want to extend an existing
     * delete operation while preserving the original.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Delete existingDelete = new Delete(Bytes.toBytes("user123"));
     * existingDelete.addFamily(Bytes.toBytes("info"));
     * AnyDelete extendedDelete = AnyDelete.of(existingDelete)
     *                                     .addFamily("additional_family")
     *                                     .addColumn("extra", "column");
     * // The copy is backed by a fresh Delete; mutating it does not affect the source
     * boolean different = extendedDelete.val() != existingDelete;   // different == true
     * int srcFamilies = existingDelete.getFamilyCellMap().size();   // srcFamilies == 1 (unchanged)
     *
     * // Edge: durability is not carried over by the copy
     * existingDelete.setDurability(Durability.SKIP_WAL);
     * Durability d = AnyDelete.of(existingDelete).getDurability();  // Durability.USE_DEFAULT
     *
     * // Edge: a null source Delete throws IllegalArgumentException
     * AnyDelete.of((Delete) null);                                  // throws IllegalArgumentException
     * }</pre>
     *
     * @param deleteToCopy the HBase Delete object to copy; must not be null
     * @return a new AnyDelete instance backed by a fresh Delete copied from {@code deleteToCopy}
     * @throws IllegalArgumentException if {@code deleteToCopy} is {@code null}
     * @throws NullPointerException if {@code deleteToCopy}'s family cell map is {@code null} (see {@code Mutation.setFamilyCellMap}) or
     *         contains a null cell list, or it carries an attribute with a {@code null} name
     * @see Delete
     * @see #val()
     */
    public static AnyDelete of(final Delete deleteToCopy) throws IllegalArgumentException, NullPointerException {
        return new AnyDelete(deleteToCopy);
    }

    /**
     * Returns the underlying HBase Delete object for direct access to native HBase operations.
     *
     * <p>This method provides access to the wrapped HBase Delete instance, allowing for advanced
     * operations not directly exposed by the AnyDelete fluent API. Use this method when you need
     * to access HBase-specific functionality or when integrating with existing HBase code.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyDelete anyDelete = AnyDelete.of("user123").addFamily("info");
     * Delete hbaseDelete = anyDelete.val();   // returns the wrapped Delete (never null)
     * byte[] row = hbaseDelete.getRow();      // row equals Bytes.toBytes("user123")
     * table.delete(hbaseDelete);              // Use with native HBase API
     *
     * // Repeated calls return the same backing instance
     * boolean same = anyDelete.val() == anyDelete.val();   // same == true
     * }</pre>
     *
     * @return the underlying HBase Delete object
     * @see Delete
     */
    public Delete val() {
        return delete();
    }

    // Covariant overrides for fluent setters inherited from package-private AnyOperationWithAttributes / AnyMutation.
    // Chaining already worked without them (javac synthesises public bridge methods on this public subclass); declaring
    // them gives these setters public, non-erased return types of this class for Javadoc, IDEs and reflection, without
    // relying on compiler-synthesised bridges. Binary compatible: bridges with the old erased descriptors are still emitted.

    @Override
    public AnyDelete setAttribute(final String name, final Object value) throws RuntimeException {
        return super.setAttribute(name, value);
    }

    @Override
    public AnyDelete setId(final String id) throws IllegalArgumentException {
        return super.setId(id);
    }

    @Override
    public AnyDelete setPriority(final int priority) {
        return super.setPriority(priority);
    }

    @Override
    public AnyDelete setDurability(final Durability durability) throws IllegalArgumentException {
        return super.setDurability(durability);
    }

    @Override
    public AnyDelete setTimestamp(final long timestamp) throws IllegalArgumentException {
        return super.setTimestamp(timestamp);
    }

    @Override
    public AnyDelete setClusterIds(final List<UUID> clusterIds) throws IllegalArgumentException, NullPointerException {
        return super.setClusterIds(clusterIds);
    }

    @Override
    public AnyDelete setCellVisibility(final CellVisibility expression) throws IllegalArgumentException, NullPointerException {
        return super.setCellVisibility(expression);
    }

    @Override
    public AnyDelete setACL(final String user, final Permission perms) throws IllegalArgumentException {
        return super.setACL(user, perms);
    }

    @Override
    public AnyDelete setACL(final Map<String, Permission> perms) throws IllegalArgumentException, NullPointerException {
        return super.setACL(perms);
    }

    @Override
    public AnyDelete setTTL(final long ttl) throws UnsupportedOperationException {
        return super.setTTL(ttl);
    }

    /**
     * Adds an existing delete-marker Cell to this delete operation.
     *
     * <p>Advanced API that delegates to {@link Delete#add(Cell)}. To be meaningful as a delete
     * marker, the supplied cell should have one of the delete cell types
     * ({@code Delete}, {@code DeleteColumn}, {@code DeleteFamily}, or
     * {@code DeleteFamilyVersion}); the underlying call does <em>not</em> enforce this, so it is
     * the caller's responsibility. The cell's row must, however, equal this delete's row, and
     * its family must be non-empty — both are enforced by the underlying API.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] row = Bytes.toBytes("user123");
     * Cell deleteMarker = new KeyValue(row, Bytes.toBytes("info"), null,
     *         HConstants.LATEST_TIMESTAMP, KeyValue.Type.DeleteFamily);
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .add(deleteMarker);   // returns same builder; numFamilies() == 1
     *
     * // Edge: a cell whose row differs from this delete's row throws IOException (WrongRowIOException)
     * Cell wrongRow = new KeyValue(Bytes.toBytes("other"), Bytes.toBytes("info"), null,
     *         HConstants.LATEST_TIMESTAMP, KeyValue.Type.DeleteFamily);
     * AnyDelete.of("user123").add(wrongRow);           // throws IOException
     * }</pre>
     *
     * @param cell an existing Cell to attach to this delete; must not be {@code null} and should be
     *             a delete-type cell whose row matches this delete's row
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if {@code cell} is {@code null}, or the matching cell has a null or empty column family
     * @throws IOException if the cell's row key does not match this mutation's row key
     * @see Cell
     * @see Delete#add(Cell)
     */
    public AnyDelete add(final Cell cell) throws IllegalArgumentException, IOException {
        N.checkArgNotNull(cell, cs.cell);

        delete().add(cell);
        return this;
    }

    /**
     * Sets a custom attribute on this delete using a raw byte-array value. This overload bypasses
     * {@link HBaseExecutor#toRawBytes(Object)} and stores the supplied array directly on the
     * wrapped HBase {@link Delete}; a {@code null} value clears the attribute.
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
     * AnyDelete delete = AnyDelete.of("user123");
     * delete.setAttribute("trace_id", Bytes.toBytes("trace-12345"));   // returns the same AnyDelete; getAttribute("trace_id") -> "trace-12345" bytes
     * delete.setAttribute("priority", Bytes.toBytes("high"));          // returns the same AnyDelete; attribute stored
     *
     * delete.setAttribute("trace_id", (byte[]) null);      // returns the same AnyDelete; clears the "trace_id" attribute
     * }</pre>
     *
     * @param name the attribute name
     * @param value the attribute value as a raw byte array; may be {@code null} to clear it
     * @return this AnyDelete instance, to allow fluent method chaining
     * @see #getAttribute(String)
     * @see #setAttribute(String, Object)
     */
    public AnyDelete setAttribute(final String name, final byte[] value) {
        delete().setAttribute(name, value);

        return this;
    }

    /**
     * Marks an entire column family for deletion.
     *
     * <p>Delegates to {@link Delete#addFamily(byte[])}. Writes a single family-level tombstone
     * that covers all columns and all versions of the family with timestamps up to the row's
     * default timestamp (i.e. the timestamp passed to the factory or last set via
     * {@link #setTimestamp(long)}, or {@code HConstants.LATEST_TIMESTAMP} when none was supplied).
     * Per HBase semantics, this
     * call overrides any previous {@code addColumn}/{@code addColumns} entries for the same
     * family on this delete.</p>
     *
     * <p>The actual storage cleanup happens lazily during major compaction; until then, the
     * tombstone masks matching cells from reads.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addFamily("preferences")     // returns same builder
     *                            .addFamily("activity_log");   // returns same builder; numFamilies() == 2
     *
     * // A later addFamily on a family already targeted by addColumns overrides that column entry
     * AnyDelete d = AnyDelete.of("user123")
     *                       .addColumns("info", "email")
     *                       .addFamily("info");                // numFamilies() == 1 (family-level tombstone wins)
     * }</pre>
     *
     * @param family the name of the column family to delete; encoded via
     *               {@link HBaseExecutor#toFamilyQualifierBytes(String)} (a {@code null} family is
     *               accepted here, but a single delete then fails with a {@code NullPointerException}
     *               while HBase builds the request; a batch delete sends it as an empty family with
     *               the client's default {@code KeyValueCodec})
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if this delete's default timestamp is negative (possible only through
     *         {@link #of(Object, long, NavigableMap)}, or {@link #of(Delete)} of a {@code Delete} built that way), or the encoded column family exceeds 127 bytes,
     *         or this delete's row is longer than 32,767 bytes (possible only through {@link #of(Delete)} of a {@code Delete} built with
     *         HBase's unchecking {@code Delete(byte[], long, NavigableMap)} constructor); the family and row are checked before the cells
     *         already queued for the family are discarded, so a failed call leaves them in place and adds no empty family
     * @see #addFamily(String, long)
     * @see #addFamilyVersion(String, long)
     */
    public AnyDelete addFamily(final String family) throws IllegalArgumentException {
        return addFamily(toFamilyQualifierBytes(family));
    }

    /**
     * Marks a column family for deletion up to the specified timestamp.
     *
     * <p>Delegates to {@link Delete#addFamily(byte[], long)}. Writes a family-level tombstone
     * covering all columns and all versions whose timestamps are less than or equal to
     * {@code timestamp}. Useful for time-based retention strategies at the family level. Per
     * HBase semantics this call overrides any previous {@code addColumn}/{@code addColumns}
     * entries for the same family on this delete.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long retentionCutoff = System.currentTimeMillis() - (30L * 24 * 60 * 60 * 1000);
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addFamily("activity_log", retentionCutoff);   // returns same builder; numFamilies() == 1
     *
     * // Edge: a negative timestamp throws IllegalArgumentException
     * AnyDelete.of("user123").addFamily("activity_log", -1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the name of the column family to delete; encoded via
     *               {@link HBaseExecutor#toFamilyQualifierBytes(String)} (a {@code null} family is
     *               accepted here, but a single delete then fails with a {@code NullPointerException}
     *               while HBase builds the request; a batch delete sends it as an empty family with
     *               the client's default {@code KeyValueCodec})
     * @param timestamp the maximum timestamp for versions to delete (inclusive); must be non-negative
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if {@code timestamp} is negative, or the encoded column family exceeds 127 bytes, or this delete's row is
     *         longer than 32,767 bytes (possible only through {@link #of(Delete)} of a {@code Delete} built with HBase's unchecking
     *         {@code Delete(byte[], long, NavigableMap)} constructor); these are checked before the cells already queued for the family
     *         are discarded, so a failed call leaves them in place and adds no empty family
     * @see #addFamily(String)
     * @see #addFamilyVersion(String, long)
     */
    public AnyDelete addFamily(final String family, final long timestamp) throws IllegalArgumentException {
        return addFamily(toFamilyQualifierBytes(family), timestamp);
    }

    /**
     * Marks an entire column family for deletion using byte array representation.
     *
     * <p>This method provides direct byte array access for performance-critical operations
     * or when working with pre-encoded family names. It deletes all columns and all versions
     * within the specified column family.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] familyBytes = Bytes.toBytes("preferences");
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addFamily(familyBytes);   // returns same builder; numFamilies() == 1
     *
     * // Chaining keeps adding distinct families
     * AnyDelete d = AnyDelete.of("user123")
     *                       .addFamily(Bytes.toBytes("cf1"))
     *                       .addFamily(Bytes.toBytes("cf2"));   // numFamilies() == 2
     * }</pre>
     *
     * @param family the column family name as a byte array (a {@code null} array is accepted here,
     *               but a single delete then fails with a {@code NullPointerException} while HBase
     *               builds the request; a batch delete sends it as an empty family with the client's
     *               default {@code KeyValueCodec})
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if this delete's default timestamp is negative (possible only through
     *         {@link #of(Object, long, NavigableMap)}, or {@link #of(Delete)} of a {@code Delete} built that way), or the encoded column family exceeds 127 bytes,
     *         or this delete's row is longer than 32,767 bytes (possible only through {@link #of(Delete)} of a {@code Delete} built with
     *         HBase's unchecking {@code Delete(byte[], long, NavigableMap)} constructor); the family and row are checked before the cells
     *         already queued for the family are discarded, so a failed call leaves them in place and adds no empty family
     * @see #addFamily(String)
     * @see #addFamily(byte[], long)
     */
    public AnyDelete addFamily(final byte[] family) throws IllegalArgumentException {
        // WHY the try/catch here and in every byte[] add* below: a failed HBase add leaves an empty family entry that the server
        // would decode as a whole-row delete; see AnyMutation.cleanupAddedEmptyFamily.
        final Delete delete = delete();
        final NavigableMap<byte[], List<Cell>> familyCellMap = delete.getFamilyCellMap();
        final int familyCount = familyCellMap.size();

        checkFamilyMarker(delete.getRow(), family, delete.getTimestamp());

        try {
            delete.addFamily(family);
        } catch (final RuntimeException e) {
            cleanupAddedEmptyFamily(familyCellMap, familyCount, family);
            throw e;
        }

        return this;
    }

    /**
     * Marks a column family for deletion up to the specified timestamp using byte array representation.
     *
     * <p>This method provides direct byte array access with timestamp control, enabling efficient
     * time-based deletion of family data when working with pre-encoded family names.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] familyBytes = Bytes.toBytes("activity_log");
     * long cutoffTime = System.currentTimeMillis() - (7L * 24 * 60 * 60 * 1000);
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addFamily(familyBytes, cutoffTime);   // returns same builder; numFamilies() == 1
     *
     * // Edge: a negative timestamp throws IllegalArgumentException
     * AnyDelete.of("user123").addFamily(familyBytes, -1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name as a byte array (a {@code null} array is accepted here,
     *               but a single delete then fails with a {@code NullPointerException} while HBase
     *               builds the request; a batch delete sends it as an empty family with the client's
     *               default {@code KeyValueCodec})
     * @param timestamp the maximum timestamp for versions to delete (inclusive); must be non-negative
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if {@code timestamp} is negative, or the encoded column family exceeds 127 bytes, or this delete's row is
     *         longer than 32,767 bytes (possible only through {@link #of(Delete)} of a {@code Delete} built with HBase's unchecking
     *         {@code Delete(byte[], long, NavigableMap)} constructor); these are checked before the cells already queued for the family
     *         are discarded, so a failed call leaves them in place and adds no empty family
     * @see #addFamily(byte[])
     * @see #addFamilyVersion(byte[], long)
     */
    public AnyDelete addFamily(final byte[] family, final long timestamp) throws IllegalArgumentException {
        final Delete delete = delete();
        final NavigableMap<byte[], List<Cell>> familyCellMap = delete.getFamilyCellMap();
        final int familyCount = familyCellMap.size();

        checkFamilyMarker(delete.getRow(), family, timestamp);

        try {
            delete.addFamily(family, timestamp);
        } catch (final RuntimeException e) {
            cleanupAddedEmptyFamily(familyCellMap, familyCount, family);
            throw e;
        }

        return this;
    }

    // WHY: HBase's Delete.addFamily clears the cells already queued for the family BEFORE it builds the family marker, so a
    // marker that then failed to build (a family over 127 bytes, such as a key of a family-map factory's map; a row over 32,767
    // bytes, such as that of of(Delete) of a Delete built with HBase's unchecking family-map constructor) left that family
    // EMPTIED: its empty cell list, sent anyway, decodes as a whole-row delete on the server. So the checks the marker's KeyValue
    // runs (KeyValue.checkParameters; with no qualifier and no value only these can fail), with its messages, run first. A
    // negative timestamp is left to HBase, which rejects it before touching the family.
    private static void checkFamilyMarker(final byte[] row, final byte[] family, final long timestamp) throws IllegalArgumentException {
        if (timestamp < 0) {
            return;
        }

        if (row != null && row.length > Short.MAX_VALUE) {
            throw new IllegalArgumentException("Row > " + Short.MAX_VALUE);
        } else if (row == null) {
            throw new IllegalArgumentException("Row is null");
        } else if (family != null && family.length > Byte.MAX_VALUE) {
            throw new IllegalArgumentException("Family > " + Byte.MAX_VALUE);
        }
    }

    /**
     * Marks all cells in the family stamped with exactly the given timestamp for deletion.
     *
     * <p>Delegates to {@link Delete#addFamilyVersion(byte[], long)}. Writes a
     * {@code DeleteFamilyVersion} tombstone that matches cells across every column in
     * {@code family} whose stamp equals {@code timestamp} (an exact, point-in-time match — not
     * "less-than-or-equal" as with {@link #addFamily(String, long)}). Useful for surgical
     * rollback of a single mutation batch that touched the family.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long specificVersion = 1609459200000L;  // Specific timestamp
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addFamilyVersion("snapshots", specificVersion);   // returns same builder; numFamilies() == 1
     *
     * // Edge: a negative timestamp throws IllegalArgumentException
     * AnyDelete.of("user123").addFamilyVersion("snapshots", -1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the name of the column family; encoded via
     *               {@link HBaseExecutor#toFamilyQualifierBytes(String)} (a {@code null} family is
     *               accepted here, but a single delete then fails with a {@code NullPointerException}
     *               while HBase builds the request; a batch delete sends it as an empty family with
     *               the client's default {@code KeyValueCodec})
     * @param timestamp the exact timestamp of the cells to delete; must be non-negative
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if {@code timestamp} is negative, or the encoded column family exceeds 127 bytes or the cell exceeds HBase's
     *         maximum size; a family entry this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addFamily(String, long)
     * @see #addColumn(String, String, long)
     */
    public AnyDelete addFamilyVersion(final String family, final long timestamp) throws IllegalArgumentException {
        return addFamilyVersion(toFamilyQualifierBytes(family), timestamp);
    }

    /**
     * Marks a specific version of an entire column family for deletion using byte array representation.
     *
     * <p>This method provides direct byte array access for deleting a specific version of the
     * entire column family, useful when working with pre-encoded family names and requiring
     * precise version control.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] familyBytes = Bytes.toBytes("snapshots");
     * long specificVersion = 1609459200000L;
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addFamilyVersion(familyBytes, specificVersion);   // returns same builder; numFamilies() == 1
     *
     * // Edge: a negative timestamp throws IllegalArgumentException
     * AnyDelete.of("user123").addFamilyVersion(familyBytes, -1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name as a byte array (a {@code null} array is accepted here,
     *               but a single delete then fails with a {@code NullPointerException} while HBase
     *               builds the request; a batch delete sends it as an empty family with the client's
     *               default {@code KeyValueCodec})
     * @param timestamp the exact timestamp of the version to delete; must be non-negative
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if {@code timestamp} is negative, or the encoded column family exceeds 127 bytes or the cell exceeds HBase's
     *         maximum size; a family entry this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addFamilyVersion(String, long)
     * @see #addFamily(byte[], long)
     */
    public AnyDelete addFamilyVersion(final byte[] family, final long timestamp) throws IllegalArgumentException {
        final Delete delete = delete();
        final NavigableMap<byte[], List<Cell>> familyCellMap = delete.getFamilyCellMap();
        final int familyCount = familyCellMap.size();

        try {
            delete.addFamilyVersion(family, timestamp);
        } catch (final RuntimeException e) {
            cleanupAddedEmptyFamily(familyCellMap, familyCount, family);
            throw e;
        }

        return this;
    }

    /**
     * Marks a single version of a specific column for deletion.
     *
     * <p>Delegates to {@link Delete#addColumn(byte[], byte[])} using this delete's default
     * timestamp ({@code HConstants.LATEST_TIMESTAMP} unless one was supplied to the factory or set
     * via {@link #setTimestamp(long)}).
     * When the default {@code LATEST_TIMESTAMP} is in effect, the region server must first issue
     * a get to discover the latest version's stamp and then write a {@code Delete} tombstone for
     * exactly that stamp — an expensive round-trip. For better performance, prefer
     * {@link #addColumns(String, String)} (deletes all versions, no server-side get) or
     * {@link #addColumn(String, String, long)} with an explicit timestamp.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addColumn("info", "email")    // returns same builder
     *                            .addColumn("info", "phone");   // returns same builder; numFamilies() == 1 (both in "info")
     *
     * // Deletes only ONE (the latest) version of the column; prefer addColumns to remove all versions
     * AnyDelete single = AnyDelete.of("user123").addColumn("info", "name");   // single-version tombstone
     * }</pre>
     *
     * @param family the column family name; encoded via
     *               {@link HBaseExecutor#toFamilyQualifierBytes(String)} (a {@code null} family is
     *               accepted here, but a single delete then fails with a {@code NullPointerException}
     *               while HBase builds the request; a batch delete sends it as an empty family with
     *               the client's default {@code KeyValueCodec})
     * @param qualifier the column qualifier name; encoded via
     *                  {@link HBaseExecutor#toFamilyQualifierBytes(String)}
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if this delete's default timestamp is negative (possible only through
     *         {@link #of(Object, long, NavigableMap)}, or {@link #of(Delete)} of a {@code Delete} built that way), or the encoded column family exceeds 127 bytes or the cell exceeds HBase's maximum size; a family entry
     *         this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addColumn(String, String, long)
     * @see #addColumns(String, String)
     */
    public AnyDelete addColumn(final String family, final String qualifier) throws IllegalArgumentException {
        return addColumn(toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier));
    }

    /**
     * Marks a specific version of a column for deletion at the exact timestamp.
     *
     * <p>This method removes only the version of the specified column that exists at exactly
     * the given timestamp. This provides precise control over which version to delete and is
     * useful for version-specific cleanup or rollback operations.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long versionToDelete = 1609459200000L;
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addColumn("info", "email", versionToDelete);   // returns same builder; numFamilies() == 1
     *
     * // Edge: a negative timestamp throws IllegalArgumentException
     * AnyDelete.of("user123").addColumn("info", "email", -1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name; encoded via
     *               {@link HBaseExecutor#toFamilyQualifierBytes(String)} (a {@code null} family is
     *               accepted here, but a single delete then fails with a {@code NullPointerException}
     *               while HBase builds the request; a batch delete sends it as an empty family with
     *               the client's default {@code KeyValueCodec})
     * @param qualifier the column qualifier name; encoded via
     *                  {@link HBaseExecutor#toFamilyQualifierBytes(String)}
     * @param timestamp the exact timestamp of the version to delete; must be non-negative
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if {@code timestamp} is negative, or the encoded column family exceeds 127 bytes or the cell exceeds HBase's
     *         maximum size; a family entry this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addColumn(String, String)
     * @see #addColumns(String, String, long)
     */
    public AnyDelete addColumn(final String family, final String qualifier, final long timestamp) throws IllegalArgumentException {
        return addColumn(toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier), timestamp);
    }

    /**
     * Marks a single version of a specific column for deletion, using byte array identifiers.
     *
     * <p>Delegates to {@link Delete#addColumn(byte[], byte[])} using this delete's default
     * timestamp ({@code HConstants.LATEST_TIMESTAMP} unless one was supplied to the factory or set
     * via {@link #setTimestamp(long)}).
     * When the default {@code LATEST_TIMESTAMP} is in effect, the region server must first issue
     * a get to discover the latest version's stamp, so this call is more expensive than the
     * timestamped variant or {@link #addColumns(byte[], byte[])}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] familyBytes = Bytes.toBytes("info");
     * byte[] qualifierBytes = Bytes.toBytes("email");
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addColumn(familyBytes, qualifierBytes);   // returns same builder; numFamilies() == 1
     *
     * // Removes only the latest version; use addColumns(byte[], byte[]) to remove every version
     * AnyDelete single = AnyDelete.of("user123").addColumn(familyBytes, qualifierBytes);   // single-version tombstone
     * }</pre>
     *
     * @param family the column family name as a byte array (a {@code null} array is accepted here,
     *               but a single delete then fails with a {@code NullPointerException} while HBase
     *               builds the request; a batch delete sends it as an empty family with the client's
     *               default {@code KeyValueCodec})
     * @param qualifier the column qualifier name as a byte array
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if this delete's default timestamp is negative (possible only through
     *         {@link #of(Object, long, NavigableMap)}, or {@link #of(Delete)} of a {@code Delete} built that way), or the encoded column family exceeds 127 bytes or the cell exceeds HBase's maximum size; a family entry
     *         this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addColumn(byte[], byte[], long)
     * @see #addColumns(byte[], byte[])
     */
    public AnyDelete addColumn(final byte[] family, final byte[] qualifier) throws IllegalArgumentException {
        final Delete delete = delete();
        final NavigableMap<byte[], List<Cell>> familyCellMap = delete.getFamilyCellMap();
        final int familyCount = familyCellMap.size();

        try {
            delete.addColumn(family, qualifier);
        } catch (final RuntimeException e) {
            cleanupAddedEmptyFamily(familyCellMap, familyCount, family);
            throw e;
        }

        return this;
    }

    /**
     * Marks a specific version of a column for deletion at the exact timestamp using byte array representation.
     *
     * <p>This method provides direct byte array access with precise timestamp control for
     * version-specific column deletion when working with pre-encoded column identifiers.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] familyBytes = Bytes.toBytes("info");
     * byte[] qualifierBytes = Bytes.toBytes("email");
     * long versionTimestamp = 1609459200000L;
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addColumn(familyBytes, qualifierBytes, versionTimestamp);   // returns same builder; numFamilies() == 1
     *
     * // Edge: a negative timestamp throws IllegalArgumentException
     * AnyDelete.of("user123").addColumn(familyBytes, qualifierBytes, -1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name as a byte array (a {@code null} array is accepted here,
     *               but a single delete then fails with a {@code NullPointerException} while HBase
     *               builds the request; a batch delete sends it as an empty family with the client's
     *               default {@code KeyValueCodec})
     * @param qualifier the column qualifier name as a byte array
     * @param timestamp the exact timestamp of the version to delete; must be non-negative
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if {@code timestamp} is negative, or the encoded column family exceeds 127 bytes or the cell exceeds HBase's
     *         maximum size; a family entry this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addColumn(byte[], byte[])
     * @see #addColumns(byte[], byte[], long)
     */
    public AnyDelete addColumn(final byte[] family, final byte[] qualifier, final long timestamp) throws IllegalArgumentException {
        final Delete delete = delete();
        final NavigableMap<byte[], List<Cell>> familyCellMap = delete.getFamilyCellMap();
        final int familyCount = familyCellMap.size();

        try {
            delete.addColumn(family, qualifier, timestamp);
        } catch (final RuntimeException e) {
            cleanupAddedEmptyFamily(familyCellMap, familyCount, family);
            throw e;
        }

        return this;
    }

    /**
     * Marks all versions of a specific column for deletion.
     *
     * <p>Delegates to {@link Delete#addColumns(byte[], byte[])}. Writes a {@code DeleteColumn}
     * tombstone covering every version of the column whose timestamp is less than or equal to
     * this delete's default timestamp ({@code HConstants.LATEST_TIMESTAMP} unless one was supplied
     * to the factory or set via {@link #setTimestamp(long)} — interpreted server-side as "every version up to the time the delete
     * is applied"). Unlike {@link #addColumn(String, String)}, no server-side get is required,
     * making this the preferred call when you intend to remove the column entirely.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addColumns("info", "email")    // returns same builder; deletes ALL versions
     *                            .addColumns("info", "phone");   // returns same builder; numFamilies() == 1
     *
     * // Unlike addColumn (single version), this removes every version of the column
     * AnyDelete allVersions = AnyDelete.of("user123").addColumns("info", "name");   // all-versions tombstone
     * }</pre>
     *
     * @param family the column family name; encoded via
     *               {@link HBaseExecutor#toFamilyQualifierBytes(String)} (a {@code null} family is
     *               accepted here, but a single delete then fails with a {@code NullPointerException}
     *               while HBase builds the request; a batch delete sends it as an empty family with
     *               the client's default {@code KeyValueCodec})
     * @param qualifier the column qualifier name; encoded via
     *                  {@link HBaseExecutor#toFamilyQualifierBytes(String)}
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if this delete's default timestamp is negative (possible only through
     *         {@link #of(Object, long, NavigableMap)}, or {@link #of(Delete)} of a {@code Delete} built that way), or the encoded column family exceeds 127 bytes or the cell exceeds HBase's maximum size; a family entry
     *         this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addColumns(String, String, long)
     * @see #addColumn(String, String)
     */
    public AnyDelete addColumns(final String family, final String qualifier) throws IllegalArgumentException {
        return addColumns(toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier));
    }

    /**
     * Marks all versions of a specific column for deletion up to the specified timestamp.
     *
     * <p>This method removes all versions of the specified column that have timestamps
     * less than or equal to the given timestamp. This is useful for time-based data
     * retention and cleanup strategies at the column level.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long retentionCutoff = System.currentTimeMillis() - (90L * 24 * 60 * 60 * 1000);
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addColumns("activity", "login_history", retentionCutoff);   // returns same builder; numFamilies() == 1
     *
     * // Edge: a negative timestamp throws IllegalArgumentException
     * AnyDelete.of("user123").addColumns("activity", "login_history", -1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name; encoded via
     *               {@link HBaseExecutor#toFamilyQualifierBytes(String)} (a {@code null} family is
     *               accepted here, but a single delete then fails with a {@code NullPointerException}
     *               while HBase builds the request; a batch delete sends it as an empty family with
     *               the client's default {@code KeyValueCodec})
     * @param qualifier the column qualifier name; encoded via
     *                  {@link HBaseExecutor#toFamilyQualifierBytes(String)}
     * @param timestamp the maximum timestamp for versions to delete (inclusive); must be non-negative
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if {@code timestamp} is negative, or the encoded column family exceeds 127 bytes or the cell exceeds HBase's
     *         maximum size; a family entry this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addColumns(String, String)
     * @see #addColumn(String, String, long)
     */
    public AnyDelete addColumns(final String family, final String qualifier, final long timestamp) throws IllegalArgumentException {
        return addColumns(toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier), timestamp);
    }

    /**
     * Marks all versions of a specific column for deletion, using byte array identifiers.
     *
     * <p>Delegates to {@link Delete#addColumns(byte[], byte[])}. Writes a {@code DeleteColumn}
     * tombstone that covers every version of the column with stamp less than or equal to this
     * delete's default timestamp. More efficient than {@link #addColumn(byte[], byte[])} because
     * it does not require a server-side get to resolve the latest version's stamp.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] familyBytes = Bytes.toBytes("info");
     * byte[] qualifierBytes = Bytes.toBytes("email");
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addColumns(familyBytes, qualifierBytes);   // returns same builder; numFamilies() == 1
     *
     * // Removes every version (no server-side get needed), unlike addColumn(byte[], byte[])
     * AnyDelete allVersions = AnyDelete.of("user123").addColumns(familyBytes, qualifierBytes);   // all-versions tombstone
     * }</pre>
     *
     * @param family the column family name as a byte array (a {@code null} array is accepted here,
     *               but a single delete then fails with a {@code NullPointerException} while HBase
     *               builds the request; a batch delete sends it as an empty family with the client's
     *               default {@code KeyValueCodec})
     * @param qualifier the column qualifier name as a byte array
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if this delete's default timestamp is negative (possible only through
     *         {@link #of(Object, long, NavigableMap)}, or {@link #of(Delete)} of a {@code Delete} built that way), or the encoded column family exceeds 127 bytes or the cell exceeds HBase's maximum size; a family entry
     *         this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addColumns(byte[], byte[], long)
     * @see #addColumn(byte[], byte[])
     */
    public AnyDelete addColumns(final byte[] family, final byte[] qualifier) throws IllegalArgumentException {
        final Delete delete = delete();
        final NavigableMap<byte[], List<Cell>> familyCellMap = delete.getFamilyCellMap();
        final int familyCount = familyCellMap.size();

        try {
            delete.addColumns(family, qualifier);
        } catch (final RuntimeException e) {
            cleanupAddedEmptyFamily(familyCellMap, familyCount, family);
            throw e;
        }

        return this;
    }

    /**
     * Marks all versions of a specific column for deletion up to the specified timestamp using byte array representation.
     *
     * <p>This method provides direct byte array access with timestamp control for efficient
     * bulk version deletion when working with pre-encoded column identifiers.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] familyBytes = Bytes.toBytes("activity");
     * byte[] qualifierBytes = Bytes.toBytes("login_history");
     * long cutoffTime = System.currentTimeMillis() - (30L * 24 * 60 * 60 * 1000);
     * AnyDelete delete = AnyDelete.of("user123")
     *                            .addColumns(familyBytes, qualifierBytes, cutoffTime);   // returns same builder; numFamilies() == 1
     *
     * // Edge: a negative timestamp throws IllegalArgumentException
     * AnyDelete.of("user123").addColumns(familyBytes, qualifierBytes, -1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name as a byte array (a {@code null} array is accepted here,
     *               but a single delete then fails with a {@code NullPointerException} while HBase
     *               builds the request; a batch delete sends it as an empty family with the client's
     *               default {@code KeyValueCodec})
     * @param qualifier the column qualifier name as a byte array
     * @param timestamp the maximum timestamp for versions to delete (inclusive); must be non-negative
     * @return this AnyDelete instance for method chaining
     * @throws IllegalArgumentException if {@code timestamp} is negative, or the encoded column family exceeds 127 bytes or the cell exceeds HBase's
     *         maximum size; a family entry this call added is removed again first, so the failed call leaves no empty family behind
     * @see #addColumns(byte[], byte[])
     * @see #addColumn(byte[], byte[], long)
     */
    public AnyDelete addColumns(final byte[] family, final byte[] qualifier, final long timestamp) throws IllegalArgumentException {
        // HBase's Delete inserts an empty family cell list into familyCellMap before constructing the tombstone cell,
        // so clean up any empty family entry added by a failing call rather than leaving a phantom whole-row/family marker.
        final Delete delete = delete();
        final NavigableMap<byte[], List<Cell>> familyCellMap = delete.getFamilyCellMap();
        final int familyCount = familyCellMap.size();

        try {
            delete.addColumns(family, qualifier, timestamp);
        } catch (final RuntimeException e) {
            cleanupAddedEmptyFamily(familyCellMap, familyCount, family);
            throw e;
        }

        return this;
    }

    /**
     * Returns the hash code value for this AnyDelete instance.
     *
     * <p>The hash code is based on the underlying HBase Delete object and is consistent
     * with the {@link #equals(Object)} method (both are identity-based on the wrapped Delete).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyDelete a = AnyDelete.of("rowKey");
     * assert a.hashCode() == a.hashCode();   // true (stable; delegates to the wrapped HBase Delete)
     *
     * // Identity-based: two distinct instances on the same row are not equal and need not
     * // share a hash code:
     * AnyDelete b = AnyDelete.of("rowKey");
     * a.equals(b);                    // returns false
     * }</pre>
     *
     * @return the hash code value for this AnyDelete
     * @see #equals(Object)
     */
    @Override
    public int hashCode() {
        return delete().hashCode();
    }

    /**
     * Compares this AnyDelete instance with another object for equality.
     *
     * <p>The comparison is delegated to the underlying HBase {@link Delete#equals(Object)}, which is
     * identity-based: two separately constructed AnyDelete instances are not equal even when they
     * carry the same row key, columns, and timestamps. In practice {@code equals} returns
     * {@code true} only for the same instance (or instances backed by the same {@link Delete}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyDelete a = AnyDelete.of("rowKey");
     * a.equals(a);                    // returns true (same instance)
     *
     * // Two separately built deletes are NOT equal, even on the same row:
     * AnyDelete b = AnyDelete.of("rowKey");
     * a.equals(b);                    // returns false
     *
     * a.equals(null);                 // returns false
     * a.equals("not an AnyDelete");   // returns false
     * }</pre>
     *
     * @param obj the object to compare with
     * @return {@code true} if the specified object is an {@code AnyDelete} whose underlying {@link Delete}
     *         is equal to this one's, {@code false} otherwise
     * @see #hashCode()
     */
    @SuppressFBWarnings
    @Override
    public boolean equals(final Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj instanceof final AnyDelete other) {
            return delete().equals(other.delete());
        }

        return false;
    }

    /**
     * Returns a string representation of this AnyDelete instance.
     *
     * <p>The string representation is delegated to the underlying HBase Delete object
     * and includes information about the row key, column families, qualifiers, and
     * timestamps configured for deletion.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyDelete a = AnyDelete.of("rowKey");
     * String s = a.toString();        // delegates to Delete.toString(); never null
     * s.contains("rowKey");           // returns true (the row key appears in the description)
     * }</pre>
     *
     * @return a string representation of the delete operation
     * @throws NullPointerException if the wrapped delete has a null family cell map, a null cell list or a null cell that falls within
     *         the column-description limit
     * @throws IllegalArgumentException if the stored TTL attribute is shorter than eight bytes
     */
    @Override
    public String toString() throws NullPointerException, IllegalArgumentException {
        return delete().toString();
    }

    /**
     * Converts a collection of AnyDelete instances to native HBase Delete objects.
     *
     * <p>This utility method extracts the underlying HBase Delete objects from a collection
     * of AnyDelete wrappers, creating a list suitable for batch delete operations with
     * the native HBase client API. This is useful when you need to perform bulk deletions
     * or when integrating with code that expects native HBase Delete objects.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * List<AnyDelete> anyDeletes = Arrays.asList(
     *     AnyDelete.of("user1").addFamily("info"),
     *     AnyDelete.of("user2").addColumn("prefs", "theme"),
     *     AnyDelete.of("user3").addColumns("activity", "logs")
     * );
     * List<Delete> deletes = AnyDelete.toDelete(anyDeletes);   // returns a list of 3, in iteration order
     * table.delete(deletes);                                   // Batch delete with native HBase API
     *
     * // An empty collection yields an empty list
     * List<Delete> none = AnyDelete.toDelete(Collections.emptyList());   // none.size() == 0
     *
     * // Edge: a null collection throws IllegalArgumentException
     * AnyDelete.toDelete(null);   // throws IllegalArgumentException
     *
     * // Edge: a null element in the collection throws IllegalArgumentException
     * AnyDelete.toDelete(Arrays.asList(AnyDelete.of("user1"), null));   // throws IllegalArgumentException
     * }</pre>
     *
     * @param anyDeletes the collection of AnyDelete instances to convert; must not be null and must not contain null elements
     * @return a list of native HBase Delete objects, in iteration order of {@code anyDeletes}
     * @throws IllegalArgumentException if {@code anyDeletes} is null, or any element of {@code anyDeletes} is null
     * @see Delete
     * @see HBaseExecutor#delete(String, Collection)
     */
    public static List<Delete> toDelete(final Collection<AnyDelete> anyDeletes) throws IllegalArgumentException {
        N.checkArgNotNull(anyDeletes, cs.anyDeletes);

        final List<Delete> deletes = new ArrayList<>(anyDeletes.size());

        for (final AnyDelete anyDelete : anyDeletes) {
            N.checkArgNotNull(anyDelete, cs.anyDelete);
            deletes.add(anyDelete.val());
        }

        return deletes;
    }
}
