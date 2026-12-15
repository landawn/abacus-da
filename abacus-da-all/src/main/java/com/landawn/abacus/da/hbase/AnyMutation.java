/*
 * Copyright (C) 2019 HaiYang Li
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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.UUID;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellScanner;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.CellVisibility;

import com.landawn.abacus.da.cs;
import com.landawn.abacus.util.N;

/**
 * Abstract base wrapper for HBase {@link Mutation} operations. Concrete subclasses include
 * {@link AnyPut}, {@link AnyDelete}, {@link AnyAppend}, and {@link AnyIncrement}.
 *
 * <p>This class implements {@link Row}, so concrete mutations expose {@link #getRow()} and can be
 * ordered alongside native HBase {@code Row} instances (e.g. via {@code Row.COMPARATOR}). Note that
 * HBase's own batch APIs only accept the native driver types — to submit through them, pass the
 * wrapped mutation (e.g. {@code anyPut.val()}). It exposes the common mutation-level controls —
 * durability, timestamp, cluster ids, cell visibility, ACLs, TTL, and family-map / cell
 * inspection — without forcing callers to deal with byte arrays.</p>
 *
 * <h2>Key features</h2>
 * <ul>
 * <li><strong>Automatic conversion</strong>: {@link String} family/qualifier names and arbitrary
 *     {@link Object} values are converted to byte arrays via {@link HBaseExecutor}.</li>
 * <li><strong>Fluent API</strong>: every setter returns {@code this} (typed as {@code AM}) for
 *     method chaining.</li>
 * <li><strong>Advanced controls</strong>: durability level, cell visibility expressions,
 *     per-user / per-map ACLs, and TTL.</li>
 * <li><strong>Cell inspection</strong>: {@link #has}, {@link #get}, {@link #getFamilyCellMap},
 *     {@link #cellScanner}, {@link #size}, {@link #numFamilies}, and {@link #isEmpty}.</li>
 * </ul>
 *
 * <h2>Common usage patterns</h2>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * AnyPut anyMutation = AnyPut.of("user123");
 *
 * // Basic mutation with durability control
 * anyMutation.setTimestamp(System.currentTimeMillis())
 *           .setDurability(Durability.SYNC_WAL)
 *           .setTTL(86400000);   // 24 hours in milliseconds
 *
 * // Security and visibility controls
 * anyMutation.setCellVisibility(new CellVisibility("SECRET&DEPT_A"))
 *           .setACL("admin", new Permission(Permission.Action.READ));
 *
 * // Query existing mutation data
 * boolean hasColumn = anyMutation.has("family", "qualifier");
 * List<Cell> cells = anyMutation.get("family", "qualifier");
 * }</pre>
 *
 * <h2>Durability levels (see {@link Durability})</h2>
 * <ul>
 * <li><strong>SKIP_WAL</strong>: fastest, no durability guarantee</li>
 * <li><strong>ASYNC_WAL</strong>: fast, asynchronous write-ahead log</li>
 * <li><strong>SYNC_WAL</strong>: synchronous write-ahead log</li>
 * <li><strong>FSYNC_WAL</strong>: strongest, forces filesystem sync</li>
 * <li><strong>USE_DEFAULT</strong>: the mutation default; defers to the table-level setting</li>
 * </ul>
 *
 * @param <AM> the concrete subtype of {@code AnyMutation}; declared so fluent setters can return
 *             {@code AM} and preserve the concrete type during chaining
 * @see AnyOperationWithAttributes
 * @see Mutation
 * @see AnyPut
 * @see AnyDelete
 * @see AnyAppend
 * @see AnyIncrement
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API Documentation</a>
 */
abstract class AnyMutation<AM extends AnyMutation<AM>> extends AnyOperationWithAttributes<AM> implements Row {

    /**
     * Constructs a new {@code AnyMutation} that delegates to the supplied HBase {@link Mutation}.
     * The wrapped mutation is stored in the superclass {@link AnyOperation#op} field.
     *
     * @param mutation the HBase {@link Mutation} to wrap; must not be {@code null}
     * @throws IllegalArgumentException if {@code mutation} is {@code null}
     */
    protected AnyMutation(final Mutation mutation) throws IllegalArgumentException {
        super(mutation);
    }

    /**
     * Returns the wrapped HBase {@link Mutation}.
     *
     * @return the mutation passed to the constructor
     */
    protected final Mutation mutation() {
        return (Mutation) op;
    }

    // Converts the Object value has(family, qualifier, [ts,] value) looks for to the bytes this kind of mutation queues for it.
    // WHY not toValueBytes for every mutation: its escape of a wrapped byte[] (an empty array as "[]", the two bytes "[]" as
    // "[91, 93]") is the form of a whole cell that a wrapper-of-byte[] property reads back, which only a Put queues (AnyPut
    // overrides this with it). An Append queues a fragment to concatenate, an Increment an 8-byte amount and a Delete a marker
    // without a value: has(...) with a wrapped array compared the escaped text with them, so it missed a queued empty fragment
    // or an amount whose eight bytes happen to be such text ("[11, 22]").
    byte[] toQueuedValueBytes(final Object value) throws RuntimeException {
        return HBaseExecutor.toRawBytes(value);
    }

    /**
     * Undoes the empty family entry a failed HBase {@code add*} call left behind. Call it from the {@code catch} of a single
     * {@code Put.addColumn}, {@code Increment.addColumn} or {@code Delete.addFamily/addFamilyVersion/addColumn/addColumns} call,
     * with the family-map size read just before that call, then rethrow the original exception.
     *
     * @param familyCellMap the wrapped mutation's family map
     * @param familyCountBefore {@code familyCellMap.size()} read immediately before the failed call
     * @param family the family the failed call was adding to
     */
    // WHY: HBase registers the family's (new, empty) cell list in the family map BEFORE it builds the cell or delete marker, so an
    // add that then fails (a family over 127 bytes, an oversized row, qualifier or cell...) leaves an EMPTY
    // cell list behind, and a caller that catches the exception and keeps using the mutation sees a family without a cell:
    // - Put: isEmpty() == false and numFamilies() == 1, so HBase's client check that rejects an empty put ("No columns to put")
    //   lets it through;
    // - Increment: hasFamilies()/numFamilies() report the family, so the "zero columns specified" check lets it through;
    // - Delete: isEmpty() turns false while size() stays 0, and the server decodes the sent delete as a phantom WHOLE-ROW delete.
    // Only the entry the failed call added is removed, and only while it is still empty; an entry that existed before the call is
    // never touched (HBase's Delete.addFamily clears its cells on success; AnyDelete.addFamily runs the marker's checks before
    // delegating, see AnyDelete.checkFamilyMarker, so a FAILED call no longer clears them, also for a family that a family-map
    // factory or a copied native mutation brought in unchecked (an oversized family name) or the oversized row of a copied
    // native mutation).
    // The family count, not a containsKey/get before the call, tells whether the call added the entry (one call adds no other
    // family): it is free on this per-cell path and never throws, whereas a key lookup on a family map not ordered by
    // Bytes.BYTES_COMPARATOR (AnyDelete.of(row, ts, familyMap) retains the caller's map) fails with ClassCastException or
    // NullPointerException BEFORE HBase's own argument checks (negative timestamp, null family) could raise their
    // IllegalArgumentException. The get below runs only after the map has grown, i.e. after it accepted this key.
    static void cleanupAddedEmptyFamily(final NavigableMap<byte[], List<Cell>> familyCellMap, final int familyCountBefore, final byte[] family) {
        if (familyCellMap.size() > familyCountBefore) {
            final List<Cell> cells = familyCellMap.get(family);

            if (cells != null && cells.isEmpty()) {
                familyCellMap.remove(family);
            }
        }
    }

    /**
     * Rejects a row longer than {@link HConstants#MAX_ROW_LENGTH} (32,767 bytes), with the message HBase's other mutation
     * constructors use. For the family-map constructors of {@code AnyDelete}, {@code AnyIncrement} and {@code AnyAppend}.
     *
     * @param row the row; may be {@code null} (left to the caller's null check)
     * @return {@code row}
     * @throws IllegalArgumentException if {@code row} is longer than {@link HConstants#MAX_ROW_LENGTH} bytes
     */
    // WHY: HBase's Mutation(byte[], long, NavigableMap) constructor, behind Delete/Increment/Append(row, ts, familyMap), checks
    // only that the row is not null or empty, not the maximum length every other constructor enforces. An oversized row was
    // accepted, and every later add then failed while building its cell, AFTER Delete.addFamily had cleared the existing
    // family's cells: the delete was left with a family without cells (isEmpty() false, size() 0), a phantom whole-row delete.
    static byte[] checkRowLength(final byte[] row) throws IllegalArgumentException {
        if (row != null && row.length > HConstants.MAX_ROW_LENGTH) {
            throw new IllegalArgumentException("Row length " + row.length + " is > " + HConstants.MAX_ROW_LENGTH);
        }

        return row;
    }

    /**
     * Returns a {@link CellScanner} over every cell this mutation will write. Lower-overhead than
     * materializing the family map; useful for inspection, debugging, or forwarding the cells to
     * other HBase APIs.
     *
     * @return a {@link CellScanner} over the cells contained in this mutation; never {@code null}
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap});
     *         thrown by this call, before a scanner is returned
     * @see CellScanner
     * @see Cell
     * @see #getFamilyCellMap()
     */
    public CellScanner cellScanner() throws NullPointerException {
        return mutation().cellScanner();
    }

    /**
     * Returns the fingerprint for this mutation. Delegates to {@link Mutation#getFingerprint()},
     * which (per HBase) includes the set of column families touched by this mutation but
     * excludes per-cell data such as qualifiers, values, and the row key.
     *
     * @return the fingerprint map produced by the wrapped HBase mutation; its keys and value
     *         shapes are defined by the concrete mutation implementation
     * @throws NullPointerException if the wrapped mutation has a null family cell map (set through
     *         {@link Mutation#setFamilyCellMap(java.util.NavigableMap)})
     * @see Mutation#getFingerprint()
     * @see #toMap()
     */
    @Override
    public Map<String, Object> getFingerprint() {
        return mutation().getFingerprint();
    }

    /**
     * Returns the durability level currently set for this mutation. The level determines how
     * strongly the mutation is persisted to the write-ahead log; higher levels reduce the risk of
     * data loss at the cost of throughput.
     *
     * @return the current durability level (defaults to {@link Durability#USE_DEFAULT} when none
     *         has been set explicitly, meaning the table-level default is applied)
     * @see #setDurability(Durability)
     * @see Durability
     */
    public Durability getDurability() {
        return mutation().getDurability();
    }

    /**
     * Sets the durability level for this mutation, trading throughput against persistence
     * guarantees. The supported levels are:
     * <ul>
     * <li><strong>SKIP_WAL</strong>: fastest, bypasses the write-ahead log (data-loss risk)</li>
     * <li><strong>ASYNC_WAL</strong>: fast, asynchronous WAL append</li>
     * <li><strong>SYNC_WAL</strong>: synchronous WAL append</li>
     * <li><strong>FSYNC_WAL</strong>: strongest, forces filesystem sync</li>
     * <li><strong>USE_DEFAULT</strong>: use the table-level setting</li>
     * </ul>
     *
     * <p>{@code null} is rejected here rather than forwarded: the wrapped HBase {@link Mutation}
     * would store it silently and only fail — with a bare {@code NullPointerException} raised deep
     * inside HBase's request encoder — when the mutation is finally executed. Pass
     * {@link Durability#USE_DEFAULT} to fall back to the table-level setting.</p>
     *
     * @param durability the durability level to apply; must not be {@code null}
     * @return this mutation instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code durability} is {@code null}
     * @see #getDurability()
     * @see Durability
     */
    public AM setDurability(final Durability durability) throws IllegalArgumentException {
        N.checkArgNotNull(durability, cs.durability);

        mutation().setDurability(durability);

        return (AM) this;
    }

    /**
     * Returns the underlying family-to-cell map. Keys are column-family names as byte arrays;
     * values are the lists of {@link Cell}s belonging to each family. The returned map is the
     * live map held by the wrapped {@link Mutation}, so mutating it changes the mutation;
     * prefer the family-specific {@link #get(String, String)} or the dedicated subclass APIs for
     * normal use.
     *
     * @return the family-to-cell {@link NavigableMap} held by the wrapped mutation; never
     *         {@code null}, but may be empty
     * @see Cell
     * @see #get(String, String)
     * @see #cellScanner()
     */
    public NavigableMap<byte[], List<Cell>> getFamilyCellMap() {
        return mutation().getFamilyCellMap();
    }

    /**
     * Returns the default timestamp set on this mutation. Cells added with explicit timestamps
     * retain those timestamps, and changing the default does not re-stamp existing cells.
     * When no timestamp has been set explicitly, HBase returns
     * {@code HConstants.LATEST_TIMESTAMP} and assigns the current server time when the mutation
     * is applied.
     *
     * @return the timestamp for this mutation, or {@code HConstants.LATEST_TIMESTAMP} when none
     *         has been set explicitly
     * @see #setTimestamp(long)
     */
    public long getTimestamp() {
        return mutation().getTimestamp();
    }

    /**
     * Sets this mutation's default timestamp, used as the version for cells added subsequently
     * without their own explicit timestamp. Cells already added are not re-stamped. The timestamp
     * drives versioning, time-based queries, and TTL / compaction decisions on the server.
     * For an {@link AnyAppend} or {@link AnyIncrement} the server keeps it only when the target
     * column has no cell yet; otherwise the result is stamped
     * {@code max(existingTimestamp + 1, serverTime)}.
     *
     * @param timestamp the timestamp to assign, in milliseconds since the epoch
     * @return this mutation instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code timestamp} is negative
     * @see #getTimestamp()
     * @see System#currentTimeMillis()
     */
    public AM setTimestamp(final long timestamp) throws IllegalArgumentException {
        mutation().setTimestamp(timestamp);

        return (AM) this;
    }

    /**
     * Returns the list of cluster UUIDs that have already consumed this mutation. Used by HBase
     * replication to suppress loops when a mutation is replicated between bidirectionally linked
     * clusters.
     *
     * @return the list of cluster UUIDs; may be empty
     * @throws IllegalStateException if the stored cluster-ID attribute is too short to decode its count or UUID entries
     * @see #setClusterIds(List)
     * @see UUID
     */
    public List<UUID> getClusterIds() throws IllegalStateException {
        return mutation().getClusterIds();
    }

    /**
     * Records the set of clusters that have already consumed this mutation. Used internally by
     * HBase replication to suppress loops; ordinary client code rarely needs to call this.
     *
     * @param clusterIds the cluster UUIDs to record; must not be {@code null} (pass an empty list
     *                   to clear the recorded clusters)
     * @return this mutation instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code clusterIds} is {@code null}
     * @throws NullPointerException if {@code clusterIds} contains a {@code null} UUID
     * @see #getClusterIds()
     * @see UUID
     */
    public AM setClusterIds(final List<UUID> clusterIds) throws IllegalArgumentException, NullPointerException {
        N.checkArgNotNull(clusterIds, cs.clusterIds);

        mutation().setClusterIds(clusterIds);

        return (AM) this;
    }

    /**
     * Returns the cell visibility expression attached to this mutation. The expression is the
     * label-algebra string evaluated by HBase's visibility-label subsystem to gate cell-level read
     * access (e.g. {@code "SECRET&DEPT_A"}).
     *
     * <p>Unlike {@link #toJson()} — which wraps HBase's {@link java.io.IOException} as an
     * {@link com.landawn.abacus.exception.UncheckedIOException} because a JSON serialization failure is non-recoverable —
     * this method intentionally surfaces the checked {@link DeserializationException}. The exception
     * signals a corrupt or undecodable stored visibility expression, a condition the caller may
     * legitimately want to detect and handle, so it is propagated rather than hidden.</p>
     *
     * @return the {@link CellVisibility} previously set, or {@code null} if none has been set
     * @throws DeserializationException if the stored visibility expression cannot be deserialized
     *         by HBase
     * @see #setCellVisibility(CellVisibility)
     * @see CellVisibility
     */
    public CellVisibility getCellVisibility() throws DeserializationException {
        return mutation().getCellVisibility();
    }

    /**
     * Attaches a cell-visibility expression that will be applied to every cell written by this
     * mutation. The expression uses HBase's label algebra; only users whose authorization tokens
     * satisfy the expression will be able to read the cells.
     *
     * <p><strong>Expression examples:</strong></p>
     * <ul>
     * <li><code>"PUBLIC"</code> - accessible to users with the {@code PUBLIC} label</li>
     * <li><code>"SECRET&amp;DEPT_A"</code> - requires both {@code SECRET} and {@code DEPT_A}</li>
     * <li><code>"(SECRET|CONFIDENTIAL)&amp;DEPT_A"</code> - combined boolean expression</li>
     * </ul>
     *
     * @param expression the {@link CellVisibility} expression to apply; must not be {@code null}
     * @return this mutation instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code expression} is {@code null}
     * @throws NullPointerException if {@code expression} carries a {@code null} label expression
     *         (raised by HBase while serializing it)
     * @see #getCellVisibility()
     * @see CellVisibility
     */
    public AM setCellVisibility(final CellVisibility expression) throws IllegalArgumentException, NullPointerException {
        N.checkArgNotNull(expression, cs.expression);

        mutation().setCellVisibility(expression);

        return (AM) this;
    }

    /**
     * Returns the serialized Access Control List attached to this mutation. The bytes are the
     * protobuf-serialized form of the user-to-permission map written by
     * {@link #setACL(String, Permission)} or {@link #setACL(Map)}.
     *
     * @return the serialized ACL bytes, or {@code null} if no ACL has been set
     * @see #setACL(String, Permission)
     * @see #setACL(Map)
     * @see Permission
     */
    public byte[] getACL() {
        return mutation().getACL();
    }

    /**
     * Grants the specified {@link Permission} to a single user on the data written by this
     * mutation. Existing ACL settings on the mutation are replaced.
     *
     * @param user the username to grant permissions to; must not be {@code null}
     * @param perms the {@link Permission} defining the allowed actions; must not be {@code null}
     * @return this mutation instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code user} or {@code perms} is {@code null}
     * @see #getACL()
     * @see #setACL(Map)
     * @see Permission
     */
    public AM setACL(final String user, final Permission perms) throws IllegalArgumentException {
        N.checkArgNotNull(user, cs.user);
        N.checkArgNotNull(perms, cs.perms);

        mutation().setACL(user, perms);

        return (AM) this;
    }

    /**
     * Grants the specified {@link Permission}s to multiple users on the data written by this
     * mutation. Existing ACL settings on the mutation are replaced.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut mutation = AnyPut.of("user123");
     * Map<String, Permission> acl = new HashMap<>();
     * acl.put("alice", new Permission(Permission.Action.READ, Permission.Action.WRITE));
     * acl.put("bob", new Permission(Permission.Action.READ));
     * mutation.setACL(acl);
     *
     * // Edge: a null map is rejected.
     * mutation.setACL((Map<String, Permission>) null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param perms a map of username to {@link Permission}; must not be {@code null}
     * @return this mutation instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code perms} is {@code null}
     * @throws NullPointerException if a username key or a permission value in {@code perms} is {@code null}
     * @see #getACL()
     * @see #setACL(String, Permission)
     * @see Permission
     */
    public AM setACL(final Map<String, Permission> perms) throws IllegalArgumentException, NullPointerException {
        N.checkArgNotNull(perms, cs.perms);

        mutation().setACL(perms);

        return (AM) this;
    }

    /**
     * Returns the Time-To-Live (TTL), in milliseconds, that will be attached to cells written by
     * this mutation. When no TTL has been set, HBase returns {@link Long#MAX_VALUE}, meaning the
     * column-family-level TTL (or none) applies.
     *
     * @return the TTL in milliseconds, or {@link Long#MAX_VALUE} if not set
     * @throws IllegalArgumentException if the stored TTL attribute is shorter than eight bytes
     * @see #setTTL(long)
     */
    public long getTTL() throws IllegalArgumentException {
        return mutation().getTTL();
    }

    /**
     * Sets the Time-To-Live (TTL), in milliseconds, for cells written by this mutation. Cells
     * older than their TTL are eligible for removal during the next major compaction. The
     * effective TTL on a cell is the minimum of the per-mutation TTL set here and the column
     * family's TTL.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut mutation = AnyPut.of("user123");
     *
     * // Set TTL to 24 hours
     * mutation.setTTL(86400000);   // 24 hours in milliseconds
     *
     * // Set TTL to 30 days
     * mutation.setTTL(2592000000L);   // 30 days in milliseconds
     * }</pre>
     *
     * @param ttl the TTL to apply, in milliseconds
     * @return this mutation instance, to allow fluent method chaining
     * @throws UnsupportedOperationException if the wrapped mutation is an HBase {@link org.apache.hadoop.hbase.client.Delete}, which does not
     *         support per-mutation TTLs
     * @see #getTTL()
     */
    public AM setTTL(final long ttl) throws UnsupportedOperationException {
        mutation().setTTL(ttl);

        return (AM) this;
    }

    /**
     * Returns every {@link Cell} already queued by this mutation that matches the given column
     * family and qualifier. The family and qualifier names are converted to bytes via
     * {@link HBaseExecutor#toFamilyQualifierBytes(String)}. Use this to inspect what will be
     * written before the mutation is sent.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut put = AnyPut.of("user123");
     * put.addColumn("profile", "name", "Alice");
     * put.addColumn("profile", "name", System.currentTimeMillis() - 1000, "Alice_Old");
     *
     * // Get all cells for the "name" column (may include multiple versions)
     * List<Cell> cells = put.get("profile", "name");
     * System.out.println("Number of versions: " + cells.size());
     * }</pre>
     *
     * @param family the column-family name
     * @param qualifier the column-qualifier name
     * @return a (possibly empty) list of matching {@link Cell}s; never {@code null}
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         or traversal of the requested family reaches a null cell in the mutable family-cell map
     * @see #get(byte[], byte[])
     * @see #has(String, String)
     * @see Cell
     */
    public List<Cell> get(final String family, final String qualifier) throws NullPointerException {
        final byte[] familyBytes = toFamilyQualifierBytes(family);
        final List<Cell> cells = mutation().getFamilyCellMap().get(familyBytes);

        if (N.isEmpty(cells)) {
            return new ArrayList<>();
        }

        return filterMatchingQualifier(cells, toFamilyQualifierBytes(qualifier));
    }

    /**
     * Byte-array variant of {@code get(String, String)}.
     *
     * @param family the column-family name as a byte array
     * @param qualifier the column-qualifier name as a byte array
     * @return a (possibly empty) list of matching {@link Cell}s; never {@code null}
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         or traversal of the requested family reaches a null cell in the mutable family-cell map
     * @see #get(String, String)
     * @see #has(byte[], byte[])
     * @see Cell
     */
    public List<Cell> get(final byte[] family, final byte[] qualifier) throws NullPointerException {
        final List<Cell> cells = mutation().getFamilyCellMap().get(family);

        if (N.isEmpty(cells)) {
            return new ArrayList<>();
        }

        return filterMatchingQualifier(cells, qualifier);
    }

    /**
     * Returns {@code true} if at least one {@link Cell} already queued by this mutation matches
     * the given family and qualifier. The family and qualifier names are converted to bytes via
     * {@link HBaseExecutor#toFamilyQualifierBytes(String)}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut put = AnyPut.of("user123");
     * put.addColumn("profile", "name", "Alice");
     *
     * if (put.has("profile", "name")) {
     *     System.out.println("Mutation will update the name column");
     * }
     * }</pre>
     *
     * @param family the column-family name
     * @param qualifier the column-qualifier name
     * @return {@code true} if at least one matching cell is present; {@code false} otherwise
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         or traversal of the requested family reaches a null cell in the mutable family-cell map
     * @see #has(String, String, long)
     * @see #has(String, String, Object)
     * @see #get(String, String)
     */
    public boolean has(final String family, final String qualifier) throws NullPointerException {
        final byte[] familyBytes = toFamilyQualifierBytes(family);
        final List<Cell> cells = mutation().getFamilyCellMap().get(familyBytes);

        return N.notEmpty(cells) && hasCell(cells, familyBytes, toFamilyQualifierBytes(qualifier), 0L, null, true, true);
    }

    /**
     * Returns {@code true} if a queued {@link Cell} matches the given family, qualifier, and
     * timestamp. All three components must match exactly.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long timestamp = System.currentTimeMillis();
     * AnyPut put = AnyPut.of("user123");
     * put.addColumn("profile", "name", timestamp, "Alice");
     *
     * // Check for specific version
     * if (put.has("profile", "name", timestamp)) {
     *     System.out.println("Mutation contains this specific version");
     * }
     * }</pre>
     *
     * @param family the column-family name
     * @param qualifier the column-qualifier name
     * @param ts the cell timestamp, in milliseconds since the epoch; any primitive {@code byte}, {@code short}, {@code char},
     *        {@code int} or {@code long} third argument selects this overload, even one meant as a cell value (see
     *        {@link #has(String, String, Object)})
     * @return {@code true} if a matching cell is queued; {@code false} otherwise
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         or traversal of the requested family reaches a null cell in the mutable family-cell map
     * @see #has(String, String)
     * @see #has(String, String, long, Object)
     */
    public boolean has(final String family, final String qualifier, final long ts) throws NullPointerException {
        final byte[] familyBytes = toFamilyQualifierBytes(family);
        final List<Cell> cells = mutation().getFamilyCellMap().get(familyBytes);

        return N.notEmpty(cells) && hasCell(cells, familyBytes, toFamilyQualifierBytes(qualifier), ts, null, false, true);
    }

    /**
     * Returns {@code true} if a queued {@link Cell} matches the given family, qualifier, and
     * value. The value is converted to bytes before comparison, as this kind of mutation queues it: via
     * {@link HBaseExecutor#toValueBytes(Object)} on an {@link AnyPut}, via {@link HBaseExecutor#toRawBytes(Object)} on an
     * {@link AnyAppend}, {@link AnyIncrement} or {@link AnyDelete} (the two differ only for a value wrapper holding a
     * {@code byte[]}, see {@code value}).
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyPut put = AnyPut.of("user123");
     * put.addColumn("profile", "name", "Alice");
     *
     * // Check if mutation will write specific value
     * if (put.has("profile", "name", "Alice")) {
     *     System.out.println("Mutation will write 'Alice' to name column");
     * }
     *
     * // This would return false
     * boolean hasBob = put.has("profile", "name", "Bob");
     *
     * // Trap: a primitive byte, short, char, int or long argument selects has(String, String, long) and is compared
     * // with the cell timestamp, not the value. Box it to look for a numeric value.
     * AnyPut counter = AnyPut.of("user123").addColumn("stats", "visits", 5);
     * counter.has("stats", "visits", 5);                    // returns false (timestamp 5)
     * counter.has("stats", "visits", Integer.valueOf(5));   // returns true
     *
     * // Trap: a boxed number is encoded as its decimal text, as AnyPut stored it above, but an AnyIncrement queues its
     * // amounts as 8-byte longs. Look for an increment amount by its bytes.
     * AnyIncrement increment = AnyIncrement.of("user123").addColumn("stats", "visits", 5L);
     * increment.has("stats", "visits", Long.valueOf(5));    // returns false (the text "5" is one byte)
     * increment.has("stats", "visits", Bytes.toBytes(5L));  // returns true
     * }</pre>
     *
     * @param family the column-family name
     * @param qualifier the column-qualifier name
     * @param value the value to look for; an empty value
     *        wrapper such as {@code Optional.empty()} encodes to {@code null} bytes like {@code null}. A primitive
     *        {@code byte}, {@code short}, {@code char}, {@code int} or {@code long} argument does not reach this overload: it selects
     *        {@link #has(String, String, long)}, which compares it with the cell timestamp; pass a boxed value instead. A boxed
     *        number is encoded as its decimal text, so it never matches an {@link AnyIncrement} amount (queued as an 8-byte
     *        long): pass {@code Bytes.toBytes(amount)} for that. On an {@link AnyPut}, a value wrapper holding a {@code byte[]}
     *        is compared in its cell form (an empty array, or one that is itself {@code "[1, 2]"}-style text, as the text of its
     *        bytes), which is how a property declared as a wrapper of {@code byte[]} is written; a cell that an entity property
     *        of another declared type ({@code Object}, {@code Optional<Object>}) wrote raw is matched by the bare
     *        {@code byte[]}. A version of a versioned property of a generic nested bean whose value type wraps {@code byte[]}
     *        (the {@code T value} of a {@code Box<HBaseColumn<Optional<byte[]>>>} property) whose array is exactly that
     *        property's legacy one-cell text ({@code "5:[1, 2]"}; see {@code HBaseExecutor.toVersionedValueBytes}) is written
     *        escaped as well, as the text of its bytes, which neither the wrapped nor the bare array matches: look for such a
     *        cell by its escaped bytes ({@code Bytes.toBytes(N.stringOf(array))}). On an {@link AnyAppend},
     *        {@link AnyIncrement} or {@link AnyDelete}, whose queued values are not
     *        such cells (an appended fragment, an amount, a marker without a value), a wrapped {@code byte[]} is compared as
     *        its raw bytes, like the bare array
     * @return {@code true} if a matching cell is queued; {@code false} otherwise
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         {@code value} is {@code null} or an empty value wrapper and a queued cell matches {@code family} and
     *         {@code qualifier}, or traversal of the requested family reaches a null cell
     * @throws RuntimeException if non-empty cells exist for {@code family} and converting {@code value} to bytes invokes a failing string conversion
     * @see #has(String, String)
     * @see #has(String, String, long, Object)
     */
    public boolean has(final String family, final String qualifier, final Object value) throws NullPointerException, RuntimeException {
        final byte[] familyBytes = toFamilyQualifierBytes(family);
        final List<Cell> cells = mutation().getFamilyCellMap().get(familyBytes);

        return N.notEmpty(cells) && hasCell(cells, familyBytes, toFamilyQualifierBytes(qualifier), 0L, toQueuedValueBytes(value), true, false);
    }

    /**
     * Returns {@code true} if a queued {@link Cell} matches all four of family, qualifier,
     * timestamp, and value. The value is converted as described for {@link #has(String, String, Object)}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long timestamp = System.currentTimeMillis();
     * AnyPut put = AnyPut.of("user123");
     * put.addColumn("profile", "name", timestamp, "Alice");
     *
     * // Check for exact match of all parameters
     * if (put.has("profile", "name", timestamp, "Alice")) {
     *     System.out.println("Found exact cell match");
     * }
     *
     * // Different timestamp would return false
     * boolean hasDifferentTs = put.has("profile", "name", timestamp - 1000, "Alice");
     * }</pre>
     *
     * @param family the column-family name
     * @param qualifier the column-qualifier name
     * @param ts the cell timestamp, in milliseconds since the epoch
     * @param value the value to look for; an empty value
     *        wrapper such as {@code Optional.empty()} encodes to {@code null} bytes like {@code null}. A boxed number is
     *        encoded as its decimal text, so it never matches an {@link AnyIncrement} amount (queued as an 8-byte long):
     *        pass {@code Bytes.toBytes(amount)} for that. A value wrapper holding a {@code byte[]} is compared in its cell form
     *        on an {@link AnyPut} and as its raw bytes on the other mutations, as described for
     *        {@link #has(String, String, Object)}
     * @return {@code true} if a matching cell is queued; {@code false} otherwise
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         {@code value} is {@code null} or an empty value wrapper and a queued cell matches {@code family} and
     *         {@code qualifier}, or traversal of the requested family reaches a null cell
     * @throws RuntimeException if non-empty cells exist for {@code family} and converting {@code value} to bytes invokes a failing string conversion
     * @see #has(String, String)
     * @see #has(String, String, long)
     * @see #has(String, String, Object)
     */
    public boolean has(final String family, final String qualifier, final long ts, final Object value) throws NullPointerException, RuntimeException {
        final byte[] familyBytes = toFamilyQualifierBytes(family);
        final List<Cell> cells = mutation().getFamilyCellMap().get(familyBytes);

        return N.notEmpty(cells) && hasCell(cells, familyBytes, toFamilyQualifierBytes(qualifier), ts, toQueuedValueBytes(value), false, false);
    }

    /**
     * Byte-array variant of {@code has(String, String)}.
     *
     * @param family the column-family name as a byte array
     * @param qualifier the column-qualifier name as a byte array
     * @return {@code true} if at least one matching cell is queued; {@code false} otherwise
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         or traversal of the requested family reaches a null cell in the mutable family-cell map
     * @see #has(String, String)
     * @see #has(byte[], byte[], long)
     */
    public boolean has(final byte[] family, final byte[] qualifier) throws NullPointerException {
        final List<Cell> cells = mutation().getFamilyCellMap().get(family);

        return N.notEmpty(cells) && hasCell(cells, family, qualifier, 0L, null, true, true);
    }

    /**
     * Byte-array variant of {@code has(String, String, long)}.
     *
     * @param family the column-family name as a byte array
     * @param qualifier the column-qualifier name as a byte array
     * @param ts the cell timestamp, in milliseconds since the epoch
     * @return {@code true} if a matching cell is queued; {@code false} otherwise
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         or traversal of the requested family reaches a null cell in the mutable family-cell map
     * @see #has(String, String, long)
     * @see #has(byte[], byte[], long, byte[])
     */
    public boolean has(final byte[] family, final byte[] qualifier, final long ts) throws NullPointerException {
        final List<Cell> cells = mutation().getFamilyCellMap().get(family);

        return N.notEmpty(cells) && hasCell(cells, family, qualifier, ts, null, false, true);
    }

    /**
     * Byte-array variant of {@code has(String, String, Object)}.
     *
     * @param family the column-family name as a byte array
     * @param qualifier the column-qualifier name as a byte array
     * @param value the value to look for as a byte array
     * @return {@code true} if a matching cell is queued; {@code false} otherwise
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         {@code value} is {@code null} and a queued cell matches {@code family} and {@code qualifier}, or traversal of the
     *         requested family reaches a null cell
     * @see #has(String, String, Object)
     * @see #has(byte[], byte[], long, byte[])
     */
    public boolean has(final byte[] family, final byte[] qualifier, final byte[] value) throws NullPointerException {
        final List<Cell> cells = mutation().getFamilyCellMap().get(family);

        return N.notEmpty(cells) && hasCell(cells, family, qualifier, 0L, value, true, false);
    }

    /**
     * Byte-array variant of {@code has(String, String, long, Object)}.
     *
     * @param family the column-family name as a byte array
     * @param qualifier the column-qualifier name as a byte array
     * @param ts the cell timestamp, in milliseconds since the epoch
     * @param value the value to look for as a byte array
     * @return {@code true} if a matching cell is queued; {@code false} otherwise
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         {@code value} is {@code null} and a queued cell matches {@code family} and {@code qualifier}, or traversal of the
     *         requested family reaches a null cell
     * @see #has(String, String, long, Object)
     * @see #has(byte[], byte[])
     */
    public boolean has(final byte[] family, final byte[] qualifier, final long ts, final byte[] value) throws NullPointerException {
        final List<Cell> cells = mutation().getFamilyCellMap().get(family);

        return N.notEmpty(cells) && hasCell(cells, family, qualifier, ts, value, false, false);
    }

    // Read directly from familyCellMap in a single lookup instead of containsKey + Mutation#get / Mutation#has:
    // HBase's Mutation#getCellList inserts a new ArrayList when a family is absent or mapped to null, which
    // mutates family -> null entries and throws UnsupportedOperationException on unmodifiable family maps.
    private static List<Cell> filterMatchingQualifier(final List<Cell> cells, final byte[] qualifier) {
        final List<Cell> result = new ArrayList<>();

        for (final Cell cell : cells) {
            if (CellUtil.matchingQualifier(cell, qualifier)) {
                result.add(cell);
            }
        }

        return result;
    }

    private static boolean hasCell(final List<Cell> cells, final byte[] family, final byte[] qualifier, final long ts, final byte[] value,
            final boolean ignoreTS, final boolean ignoreValue) {
        // Match HBase Mutation#has evaluation order: value comparison runs before timestamp comparison so a null
        // value throws NullPointerException whenever a cell matches both family and qualifier.
        for (final Cell cell : cells) {
            if (CellUtil.matchingFamily(cell, family) && CellUtil.matchingQualifier(cell, qualifier) && (ignoreValue || CellUtil.matchingValue(cell, value))
                    && (ignoreTS || cell.getTimestamp() == ts)) {
                return true;
            }
        }

        return false;
    }

    /**
     * Returns the row key this mutation targets. Implementation of {@link Row#getRow()} —
     * every cell queued in this mutation belongs to this row.
     *
     * @return the row key as a byte array; never {@code null}
     */
    @Override
    public byte[] getRow() {
        return mutation().getRow();
    }

    /**
     * Returns whether this mutation's family-to-cell map has no entries. This does not indicate
     * that executing the mutation is a no-op: a {@link AnyDelete} with no column selections deletes
     * the row, while HBase rejects empty puts, appends, and increments.
     *
     * @return {@code true} if the family-to-cell map is empty; {@code false} otherwise
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap})
     * @see #size()
     */
    public boolean isEmpty() throws NullPointerException {
        return mutation().isEmpty();
    }

    /**
     * Returns the total number of {@link Cell}s queued in this mutation, summed across all
     * families. For example, three columns in one family plus two columns in another family
     * yields {@code 5}.
     *
     * @return the total number of cells in this mutation
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         or the family-cell map contains a null cell list
     * @see #isEmpty()
     * @see #numFamilies()
     */
    public int size() throws NullPointerException {
        return mutation().size();
    }

    /**
     * Returns the number of entries in the family-to-cell map. For example, queueing cells in
     * {@code "cf1"} and {@code "cf2"} yields {@code 2}, regardless of how many cells are in each.
     * An entry whose list was emptied through the live map still contributes to this count.
     *
     * @return the number of column families in this mutation
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap})
     * @see #size()
     */
    public int numFamilies() throws NullPointerException {
        return mutation().numFamilies();
    }

    /**
     * Returns the approximate heap footprint of this mutation in bytes, including the row key,
     * queued cells, and internal data structures. Useful for sizing batches.
     *
     * @return the approximate on-heap size, in bytes
     * @throws NullPointerException if the wrapped mutation has a {@code null} family cell map (see {@code Mutation.setFamilyCellMap}),
     *         the family-cell map contains a null family or cell list, a cell list contains a null cell, or an attribute has a null name
     */
    public long heapSize() throws NullPointerException {
        return mutation().heapSize();
    }

    /**
     * Compares this mutation with another {@link Row} by row key. Implementation of
     * {@link Row#compareTo(Row)}, delegated to the wrapped {@link Mutation}.
     *
     * @param other the {@link Row} to compare with
     * @return a negative integer, zero, or a positive integer as this row key is less than,
     *         equal to, or greater than the other row's key
     * @throws NullPointerException if {@code other} is {@code null}
     * @deprecated As of HBase 2.0.0; will be removed in HBase 3.0.0. Use {@link Row#COMPARATOR}
     *             instead.
     */
    @Override
    @Deprecated
    public int compareTo(final Row other) throws NullPointerException {
        return mutation().compareTo(other);
    }
}
