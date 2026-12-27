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
import static com.landawn.abacus.da.hbase.HBaseExecutor.toRowKeyBytes;

import java.io.IOException;
import java.util.Map;
import java.util.NavigableSet;

import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Cursor;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.IsolationLevel;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Scan.ReadType;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.IncompatibleFilterException;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.Authorizations;

import com.landawn.abacus.annotation.SuppressFBWarnings;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.util.N;

/**
 * Fluent wrapper around HBase's {@link Scan} with automatic conversion of row keys, families
 * and qualifiers to byte arrays. {@link #val()} returns the backing scan by reference.
 * <h2>Scan range semantics</h2>
 * <ul>
 *   <li><b>Start row</b> is <i>inclusive</i> by default and can be flipped with
 *       {@link #withStartRow(Object, boolean)}; if it does not exist the scanner advances to the
 *       next row in the scan direction.</li>
 *   <li><b>Stop row</b> is <i>exclusive</i> by default and can be flipped with
 *       {@link #withStopRow(Object, boolean)}.</li>
 *   <li><b>Open bounds</b>: a {@code null} start or stop row, or one that converts to no bytes (an empty
 *       {@code Optional}/{@code Nullable}/{@code OptionalInt} and the like, a {@code Holder} of {@code null}), is
 *       stored as the empty row, which leaves that end of the range unbounded.</li>
 *   <li>{@link #setStartStopRowForPrefixScan(Object)} sets both bounds for a prefix in either
 *       direction without a server-side filter.</li>
 *   <li>{@link #setReversed(boolean)} scans from the upper bound toward the lower bound.
 *       This wrapper reorders its prefix bounds automatically. For explicit bounds, supply
 *       the higher key as the start row and the lower key as the stop row.</li>
 * </ul>
 *
 * <h2>Throughput tuning</h2>
 * <ul>
 *   <li>{@link #setCaching(int)} caps the number of <em>rows</em> fetched in a scanner request.</li>
 *   <li>{@link #setBatch(int)} caps the number of <em>cells</em> in each {@code Result}, splitting
 *       wide rows across results when necessary.</li>
 *   <li>{@link #setMaxResultSize(long)} controls the requested response size per RPC. It does not cap
 *       the memory needed to assemble a complete row; use batching or partial results when processing wide rows.</li>
 *   <li>{@link #setLimit(int)} bounds the total number of rows returned by the scan.</li>
 *   <li>{@link #setAsyncPrefetch(boolean)} lets the client overlap I/O with processing.</li>
 * </ul>
 *
 * <h2>Time range and versions</h2>
 * <p>{@link #setTimeRange(long, long)} restricts the scan to cells whose timestamp falls within
 * {@code [minStamp, maxStamp)}. {@link #setTimestamp(long)} is a convenience for the single-point
 * range {@code [timestamp, timestamp + 1)}. By default at most one version per cell is returned;
 * use {@link #readVersions(int)} or {@link #readAllVersions()} to retrieve more.</p>
 *
 * <h2>Filters and raw scans</h2>
 * <p>Server-side {@link Filter} chains are configured via {@link #setFilter(Filter)}.
 * {@link #setRaw(boolean)} enables a raw scan that surfaces delete markers (tombstones) for
 * administrative or debugging use.</p>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * AnyScan scan = AnyScan.create()
 *     .withStartRow("user_001")
 *     .withStopRow("user_999")
 *     .addFamily("data")
 *     .setLimit(100)
 *     .setCaching(10);
 * }</pre>
 *
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API Documentation</a>
 * @see org.apache.hadoop.hbase.client.Scan
 * @see AnyGet
 */
public final class AnyScan extends AnyQuery<AnyScan> {

    // Retain only the two array references already held by Scan, and only for a prefix set through this wrapper.
    private byte[] prefixLower;
    private byte[] prefixUpper;

    /**
     * Constructs a new AnyScan with default configuration.
     *
     * <p>Creates an empty scan that will scan all rows and columns in a table unless further
     * configured with row ranges, families, or filters. Package-private; callers should use the
     * {@link #create()} factory method.</p>
     */
    AnyScan() {
        super(new Scan());
    }

    /**
     * Constructs a new AnyScan that starts scanning at the specified row.
     *
     * <p>If the specified row does not exist, the scanner starts from the next lexicographically
     * greater row. Package-private; callers should use {@link #create()} chained with
     * {@link #withStartRow(Object)}.</p>
     *
     * @param startRow row to start scanner at or after; converted via {@link HBaseExecutor}
     *                 ({@code null} is stored as the empty, unbounded row)
     * @throws IllegalArgumentException if {@code startRow} is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (see {@link HBaseExecutor}), or the converted {@code startRow} exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code startRow} to bytes invokes a failing string conversion
     * @deprecated Use {@code AnyScan.create().withStartRow(startRow)} instead.
     */
    @Deprecated
    AnyScan(final Object startRow) throws IllegalArgumentException, RuntimeException {
        super(new Scan(toRowBoundBytes(startRow, HConstants.EMPTY_START_ROW)));
    }

    /**
     * Constructs a new AnyScan for the range of rows specified. Package-private; callers should use
     * {@link #create()} chained with {@link #withStartRow(Object)} and {@link #withStopRow(Object)}.
     *
     * @param startRow row to start scanner at or after (inclusive); {@code null} is stored as the empty, unbounded row
     * @param stopRow row to stop scanner before (exclusive); {@code null} is stored as the empty, unbounded row
     * @throws IllegalArgumentException if {@code startRow} or {@code stopRow} is an HBase operation or {@code Any*} wrapper
     *         (bare or held by a present value wrapper, collection or array; see {@link HBaseExecutor}), or either converted row key exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code startRow}, {@code stopRow} to bytes invokes a failing string conversion
     * @deprecated Use {@code AnyScan.create().withStartRow(startRow).withStopRow(stopRow)} instead.
     */
    @Deprecated
    AnyScan(final Object startRow, final Object stopRow) throws IllegalArgumentException, RuntimeException {
        super(new Scan(toRowBoundBytes(startRow, HConstants.EMPTY_START_ROW), toRowBoundBytes(stopRow, HConstants.EMPTY_END_ROW)));
    }

    /**
     * Constructs a new AnyScan that starts scanning at the specified row with a filter. Package-private;
     * callers should use {@link #create()} chained with {@link #withStartRow(Object)} and
     * {@link #setFilter(Filter)}.
     *
     * @param startRow row to start scanner at or after; {@code null} is stored as the empty, unbounded row
     * @param filter the {@link Filter} to apply to the scan
     * @throws IllegalArgumentException if {@code startRow} is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (see {@link HBaseExecutor}), or the converted {@code startRow} exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code startRow} to bytes invokes a failing string conversion
     * @deprecated Use {@code AnyScan.create().withStartRow(startRow).setFilter(filter)} instead.
     */
    @Deprecated
    AnyScan(final Object startRow, final Filter filter) throws IllegalArgumentException, RuntimeException {
        super(new Scan(toRowBoundBytes(startRow, HConstants.EMPTY_START_ROW), filter));
    }

    /**
     * Constructs a new AnyScan wrapping an existing HBase {@link Scan} object.
     *
     * <p>The supplied {@link Scan} is wrapped by reference, not copied. Passing {@code null} will
     * result in an {@link IllegalArgumentException}. Package-private; callers should use
     * {@link #of(Scan)}.</p>
     *
     * @param scan the HBase {@link Scan} object to wrap; must not be {@code null}
     * @throws IllegalArgumentException if {@code scan} is {@code null}
     */
    AnyScan(final Scan scan) throws IllegalArgumentException {
        super(scan);
    }

    private Scan scan() {
        return (Scan) op;
    }

    /**
     * Constructs a new AnyScan from an existing {@link Get} operation.
     *
     * <p>This constructor converts a point lookup into a single-row scan, preserving the families,
     * qualifiers, time range and other settings configured on the {@link Get}. The conversion is
     * delegated to the underlying {@link Scan#Scan(Get)} constructor after {@code get} is validated
     * to be non-{@code null}. Package-private; callers should use {@link #of(Get)}.</p>
     *
     * @param get the {@link Get} operation to convert to a {@link Scan}; must not be {@code null}
     * @throws IllegalArgumentException if {@code get} is {@code null}
     * @throws ArrayIndexOutOfBoundsException if {@code get} contains an empty isolation-level attribute or an invalid
     *         isolation-level ordinal
     * @throws NullPointerException if {@code get}'s column-family time-range map contains a null range
     */
    AnyScan(final Get get) throws IllegalArgumentException, ArrayIndexOutOfBoundsException, NullPointerException {
        this(new Scan(N.checkArgNotNull(get, cs.get)));
    }

    // A null row bound must not reach the wrapped Scan: HBase's sync scanner treats only the EMPTY array as
    // unbounded (ConnectionUtils.isEmptyStartRow/isEmptyStopRow use Bytes.equals(row, EMPTY), false for null).
    // A null stop row ended a forward scan after its first region, a null start row made a reversed scan read
    // only the first region, and an exclusive null start row threw NullPointerException when the scanner opened.
    // Store the empty row instead, as Scan's defaults and setStartStopRowForPrefixScan(null) do. The same holds for a
    // row that converts to null bytes, i.e. an empty value wrapper such as Optional.empty() (see toRowKeyBytes).
    private static byte[] toRowBoundBytes(final Object row, final byte[] emptyRow) throws RuntimeException {
        final byte[] rowBytes = row == null ? null : toRowKeyBytes(row);

        return rowBytes == null ? emptyRow : rowBytes;
    }

    /**
     * Creates a new AnyScan instance with default configuration.
     * <p>
     * This is a factory method that provides a convenient way to create new AnyScan instances.
     * The returned scan will include all rows and columns unless further configured.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Create a basic scan
     * AnyScan scan = AnyScan.create();
     * boolean families = scan.hasFamilies();   // returns false (scans all families)
     *
     * // Create and configure a scan with method chaining
     * AnyScan configuredScan = AnyScan.create()
     *                                 .withStartRow("user_100")
     *                                 .withStopRow("user_999")
     *                                 .addFamily("data")
     *                                 .setLimit(100)
     *                                 .setCaching(10);
     * int limit = configuredScan.getLimit();   // returns 100
     * }</pre>
     *
     * @return a new AnyScan instance with default configuration
     */
    public static AnyScan create() {
        return new AnyScan();
    }

    /**
     * Creates a new AnyScan whose inclusive start row is the row recorded by a cursor.
     * <p>
     * HBase emits cursor-only results to report server progress when a scanner response cannot
     * otherwise return a normal result (for example, on a heartbeat). This factory copies only
     * that row position; column families, filters, stop row, limit, and all other settings must be
     * applied again. Because the generated start row is inclusive, the cursor row can be visited
     * again and this method is not an exact, duplicate-free pagination checkpoint.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Enable progress cursors on a scan.
     * AnyScan initialScan = AnyScan.create()
     *                              .setNeedCursorResult(true)
     *                              .withStopRow("user_999")
     *                              .addFamily("data");
     *
     * Cursor progress = null;
     * try (ResultScanner scanner = table.getScanner(initialScan.val())) {
     *     for (Result result : scanner) {
     *         if (result.isCursor()) {
     *             progress = result.getCursor();
     *             break;
     *         }
     *         // Process a normal data result.
     *     }
     * }
     * if (progress != null) {
     *     AnyScan resumedScan = AnyScan.createScanFromCursor(progress)
     *                                    .withStopRow("user_999")
     *                                    .addFamily("data"); // reapply every required setting
     * }
     *
     * // A null cursor is rejected.
     * AnyScan.createScanFromCursor((Cursor) null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param cursor the non-null server-progress cursor whose row becomes the inclusive start row
     * @return a new AnyScan configured only with the cursor row as its (inclusive) start row; a {@code null} cursor row
     *         is replaced by {@link HConstants#EMPTY_START_ROW} (an unbounded start)
     * @throws IllegalArgumentException if {@code cursor} is {@code null}, or the cursor's row key exceeds
     *         32,767 bytes
     * @see #setNeedCursorResult(boolean)
     */
    public static AnyScan createScanFromCursor(final Cursor cursor) throws IllegalArgumentException {
        N.checkArgNotNull(cursor, cs.cursor);

        final Scan scan = Scan.createScanFromCursor(cursor);

        // Normalize a null cursor row to EMPTY_START_ROW for consistency with toRowBoundBytes:
        // HBase's synchronous scanner checks Bytes.equals(row, EMPTY_START_ROW), not null, for unbounded start.
        if (scan.getStartRow() == null) {
            scan.withStartRow(HConstants.EMPTY_START_ROW);
        }

        return new AnyScan(scan);
    }

    /**
     * Creates a Scan operation starting at the specified row.
     *
     * <p>If the specified row does not exist, the Scanner will start from the
     * next closest row after the specified row.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.of("user_001");
     * byte[] start = scan.getStartRow();   // returns the bytes of "user_001"
     *
     * // A null start row is tolerated: it is stored as the empty (unbounded) row.
     * AnyScan nullStart = AnyScan.of((Object) null);   // no exception
     * int nullLen = nullStart.getStartRow().length;    // returns 0
     *
     * // An empty byte[] start row is also tolerated.
     * AnyScan emptyStart = AnyScan.of(new byte[0]);    // no exception
     * int len = emptyStart.getStartRow().length;       // returns 0
     * }</pre>
     *
     * @param startRow row to start scanner at or after; {@code null} is stored as the empty, unbounded row
     * @return a new AnyScan instance configured with the specified start row
     * @throws IllegalArgumentException if {@code startRow} is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (see {@link HBaseExecutor}), or the converted {@code startRow} exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code startRow} to bytes invokes a failing string conversion
     * @deprecated Use {@code AnyScan.create().withStartRow(startRow)} instead.
     */
    @Deprecated
    public static AnyScan of(final Object startRow) throws IllegalArgumentException, RuntimeException {
        return new AnyScan(startRow);
    }

    /**
     * Creates a Scan operation for the range of rows specified.
     *
     * <p>This delegates to HBase's deprecated {@code Scan(byte[], byte[])} constructor, which keeps
     * a legacy rule: when the start and stop rows are equal (and non-empty) the stop row becomes
     * <i>inclusive</i>, so the scan is a single-row "get scan". The suggested replacement
     * {@code create().withStartRow(row).withStopRow(row)} keeps the stop row exclusive and
     * therefore matches no rows in that case.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.of("a", "z");
     * byte[] start = scan.getStartRow();   // returns the bytes of "a"
     * byte[] stop = scan.getStopRow();     // returns the bytes of "z" (exclusive)
     *
     * // Edge: equal start and stop rows make a single-row scan (stop row inclusive).
     * boolean single = AnyScan.of("a", "a").isGetScan();   // returns true
     *
     * // A null start or stop row is tolerated; it is stored as the empty (unbounded) row.
     * AnyScan nullStart = AnyScan.of((Object) null, "z");   // no exception
     * int len = nullStart.getStartRow().length;             // returns 0
     * }</pre>
     *
     * @param startRow row to start scanner at or after (inclusive); {@code null} is stored as the empty, unbounded row
     * @param stopRow row to stop scanner before (exclusive); {@code null} is stored as the empty, unbounded row
     * @return a new AnyScan instance configured with the specified start and stop rows
     * @throws IllegalArgumentException if {@code startRow} or {@code stopRow} is an HBase operation or {@code Any*} wrapper
     *         (bare or held by a present value wrapper, collection or array; see {@link HBaseExecutor}), or either converted row key exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code startRow}, {@code stopRow} to bytes invokes a failing string conversion
     * @deprecated Use {@code AnyScan.create().withStartRow(startRow).withStopRow(stopRow)} instead.
     */
    @Deprecated
    public static AnyScan of(final Object startRow, final Object stopRow) throws IllegalArgumentException, RuntimeException {
        return new AnyScan(startRow, stopRow);
    }

    /**
     * Creates a Scan operation starting at the specified row with a filter.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Filter filter = new PrefixFilter(Bytes.toBytes("user_"));
     * AnyScan scan = AnyScan.of("user_001", filter);
     * byte[] start = scan.getStartRow();   // returns the bytes of "user_001"
     * boolean has = scan.hasFilter();      // returns true
     * Filter f = scan.getFilter();         // returns the same filter instance
     * }</pre>
     *
     * @param startRow row to start scanner at or after; {@code null} is stored as the empty, unbounded row
     * @param filter the filter to apply to the scan
     * @return a new AnyScan instance configured with the specified start row and filter
     * @throws IllegalArgumentException if {@code startRow} is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (see {@link HBaseExecutor}), or the converted {@code startRow} exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code startRow} to bytes invokes a failing string conversion
     * @deprecated Use {@code AnyScan.create().withStartRow(startRow).setFilter(filter)} instead.
     */
    @Deprecated
    public static AnyScan of(final Object startRow, final Filter filter) throws IllegalArgumentException, RuntimeException {
        return new AnyScan(startRow, filter);
    }

    /**
     * Creates a new AnyScan that wraps (does not copy) an existing HBase Scan object.
     *
     * <p>The returned AnyScan stores the supplied Scan by reference. Subsequent mutations
     * performed through the returned AnyScan are applied to the same underlying Scan and
     * are therefore visible to any other code that retains a reference to the original.
     * If isolation is required, copy the Scan before calling this method (for example via
     * {@code new Scan(originalScan)}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Scan raw = new Scan();
     * raw.setCaching(99);
     * AnyScan scan = AnyScan.of(raw);
     * Scan backing = scan.val();        // returns the same Scan instance (raw == backing)
     * int caching = scan.getCaching();  // returns 99
     *
     * // A null Scan is rejected.
     * AnyScan.of((Scan) null);          // throws IllegalArgumentException
     * }</pre>
     *
     * @param scan the HBase Scan object to wrap; must not be null
     * @return a new AnyScan instance that wraps the provided Scan by reference
     * @throws IllegalArgumentException if {@code scan} is null
     */
    public static AnyScan of(final Scan scan) throws IllegalArgumentException {
        return new AnyScan(scan);
    }

    /**
     * Creates a new AnyScan instance from an existing Get operation.
     * <p>
     * This factory method converts a Get operation into a Scan operation,
     * preserving the families, qualifiers, time range and other settings from the original Get.
     * </p>
     *
     * <p>HBase's {@link Scan#Scan(Get)} constructor does not copy the Get's family map: the new scan
     * and {@code get} share the same live map, so adding or removing families/columns through the
     * returned AnyScan also changes {@code get} (and vice versa). Pass a copy
     * ({@code new Get(get)}) if the Get must stay unchanged. A scan has no counterpart of
     * {@link Get#setCheckExistenceOnly(boolean)}, so a scan made from an existence check returns the row's cells.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Get get = new Get(Bytes.toBytes("row1"));
     * AnyScan scan = AnyScan.of(get);
     * byte[] start = scan.getStartRow();   // returns the bytes of "row1"
     * boolean getScan = scan.isGetScan();  // returns true (single-row scan)
     *
     * // A null Get is rejected.
     * AnyScan.of((Get) null);              // throws IllegalArgumentException
     * }</pre>
     *
     * @param get the Get operation to convert to a Scan; must not be null
     * @return a new AnyScan instance created from the Get operation
     * @throws IllegalArgumentException if {@code get} is {@code null}
     * @throws ArrayIndexOutOfBoundsException if {@code get} contains an empty isolation-level attribute or an invalid
     *         isolation-level ordinal
     * @throws NullPointerException if {@code get}'s column-family time-range map contains a null range
     */
    public static AnyScan of(final Get get) throws IllegalArgumentException, ArrayIndexOutOfBoundsException, NullPointerException {
        return new AnyScan(get);
    }

    /**
     * Creates a new AnyScan instance from an existing {@link AnyGet} operation.
     *
     * <p>Converts a point lookup into a single-row scan, preserving the families, qualifiers,
     * time range and other settings configured on {@code get}. As with {@link #of(Get)}, HBase's
     * {@link Scan#Scan(Get)} constructor shares the underlying Get's live family map, so adding or
     * removing families/columns through either wrapper is visible on both. An existence-only setting is not carried over.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyGet get = AnyGet.of("row1").addFamily("info");
     * AnyScan scan = AnyScan.of(get);
     * byte[] start = scan.getStartRow();   // returns the bytes of "row1"
     * boolean getScan = scan.isGetScan();  // returns true (single-row scan)
     *
     * // A null AnyGet is rejected.
     * AnyScan.of((AnyGet) null);           // throws IllegalArgumentException
     * }</pre>
     *
     * @param get the {@link AnyGet} operation to convert to a Scan; must not be {@code null}
     * @return a new AnyScan instance created from the Get operation
     * @throws IllegalArgumentException if {@code get} is {@code null}
     * @throws ArrayIndexOutOfBoundsException if {@code get} contains an empty isolation-level attribute or an invalid
     *         isolation-level ordinal
     * @throws NullPointerException if {@code get}'s column-family time-range map contains a null range
     * @see #of(Get)
     * @see AnyGet
     */
    public static AnyScan of(final AnyGet get) throws IllegalArgumentException, ArrayIndexOutOfBoundsException, NullPointerException {
        N.checkArgNotNull(get, cs.get);

        return new AnyScan(get.val());
    }

    /**
     * Returns the underlying HBase {@link Scan} object.
     *
     * <p>This method provides access to the native HBase {@link Scan} instance, which can be useful
     * when you need to interact directly with HBase APIs that expect the native type. Mutations
     * performed on the returned object are visible to this {@link AnyScan} and vice versa.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().setCaching(50);
     * Scan native_ = scan.val();                  // returns the backing Scan; never null
     * int caching = native_.getCaching();         // returns 50 (mutations are shared)
     * boolean same = (scan.val() == scan.val());  // returns true (same instance)
     * }</pre>
     *
     * @return the underlying {@link Scan} object; never {@code null}
     */
    public Scan val() {
        return scan();
    }

    // Covariant overrides of the setters declared by the package-private bases AnyOperationWithAttributes and AnyQuery.
    // Without them the public API seen by Javadoc, IDEs and reflection would be compiler bridges that return an erased base type.

    @Override
    public AnyScan setAttribute(final String name, final byte[] value) throws IllegalArgumentException {
        return super.setAttribute(name, value);
    }

    @Override
    public AnyScan setAttribute(final String name, final Object value) throws IllegalArgumentException, RuntimeException {
        return super.setAttribute(name, value);
    }

    @Override
    public AnyScan setId(final String id) throws IllegalArgumentException {
        return super.setId(id);
    }

    @Override
    public AnyScan setPriority(final int priority) {
        return super.setPriority(priority);
    }

    @Override
    public AnyScan setFilter(final Filter filter) throws IncompatibleFilterException {
        return super.setFilter(filter);
    }

    @Override
    public AnyScan setAuthorizations(final Authorizations authorizations) throws IllegalArgumentException, NullPointerException {
        return super.setAuthorizations(authorizations);
    }

    @Override
    public AnyScan setACL(final String user, final Permission perms) throws IllegalArgumentException {
        return super.setACL(user, perms);
    }

    @Override
    public AnyScan setACL(final Map<String, Permission> perms) throws IllegalArgumentException, NullPointerException {
        return super.setACL(perms);
    }

    @Override
    public AnyScan setConsistency(final Consistency consistency) throws IllegalArgumentException {
        return super.setConsistency(consistency);
    }

    @Override
    public AnyScan setReplicaId(final int id) {
        return super.setReplicaId(id);
    }

    @Override
    public AnyScan setIsolationLevel(final IsolationLevel level) throws IllegalArgumentException {
        return super.setIsolationLevel(level);
    }

    @Override
    public AnyScan setQueryMetricsEnabled(final boolean enabled) {
        return super.setQueryMetricsEnabled(enabled);
    }

    @Override
    public AnyScan setLoadColumnFamiliesOnDemand(final boolean value) {
        return super.setLoadColumnFamiliesOnDemand(value);
    }

    /**
     * Checks if this scan is effectively a Get operation.
     * <p>
     * Returns true if this scan has been configured to retrieve a single row,
     * making it equivalent to a Get operation in terms of behavior.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean get = scan.isGetScan();   // returns false (open-ended scan)
     *
     * // A scan derived from a Get behaves like a Get.
     * AnyScan fromGet = AnyScan.of(new Get(Bytes.toBytes("row1")));
     * boolean isGet = fromGet.isGetScan();   // returns true
     * }</pre>
     *
     * @return {@code true} if this scan behaves like a Get operation; {@code false} otherwise
     */
    public boolean isGetScan() {
        return scan().isGetScan();
    }

    /**
     * Checks if this scan has any column families specified.
     * <p>
     * Returns true if at least one column family has been added to this scan.
     * If no families are specified, the scan will include all families in the table.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean before = scan.hasFamilies();   // returns false (scans all families)
     *
     * scan.addFamily("cf");
     * boolean after = scan.hasFamilies();    // returns true
     * }</pre>
     *
     * @return {@code true} if column families have been specified; {@code false} otherwise
     */
    public boolean hasFamilies() {
        return scan().hasFamilies();
    }

    /**
     * Returns the number of column families that have been specified for this scan.
     * <p>
     * This count includes all column families that have been explicitly added using
     * {@link #addFamily(String)} or {@link #addColumn(String, String)} methods.
     * If no families are specified, this returns 0 and the scan will include all families.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * int empty = scan.numFamilies();   // returns 0
     *
     * scan.addFamily("cf1").addFamily("cf2");
     * int count = scan.numFamilies();   // returns 2
     * }</pre>
     *
     * @return the number of column families specified for this scan
     * @see #hasFamilies()
     * @see #addFamily(String)
     */
    public int numFamilies() {
        return scan().numFamilies();
    }

    /**
     * Returns an array of all column family names specified for this scan.
     *
     * <p>This method provides access to all column families that have been added to the scan.
     * The returned array contains byte arrays representing the family names. Returns {@code null}
     * if no families have been added (in which case the scan covers every family in the table).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * byte[][] none = scan.getFamilies();   // returns null (no families added)
     *
     * scan.addFamily("cf1").addFamily("cf2");
     * byte[][] families = scan.getFamilies();   // returns a length-2 array
     * }</pre>
     *
     * @return an array of column family names as byte arrays; {@code null} if no families specified
     * @see #addFamily(String)
     * @see #numFamilies()
     */
    public byte[][] getFamilies() {
        return scan().getFamilies();
    }

    /**
     * Adds a column family to this scan to retrieve all columns from that family.
     * <p>
     * When a family is added without specific qualifiers, all columns within that
     * family will be retrieved. This is useful for getting all data associated with
     * a particular column family in HBase. Per HBase semantics, this call overrides any
     * previous {@link #addColumn(String, String)} entries for the same family (the family is
     * reset to "all qualifiers").
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create()
     *                      .addFamily("userdata")     // returns this scan
     *                      .addFamily("preferences"); // returns this scan
     * int count = scan.numFamilies();                 // returns 2
     * }</pre>
     *
     * @param family the column family name, encoded as UTF-8
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code family} is null, empty or longer than 127 bytes
     * @see #addColumn(String, String)
     * @see #addFamily(byte[])
     */
    public AnyScan addFamily(final String family) throws IllegalArgumentException {
        return addFamily(toFamilyQualifierBytes(family));
    }

    /**
     * Adds a column family to this scan using a byte array identifier.
     * <p>
     * This method provides the same functionality as {@link #addFamily(String)} but
     * accepts a pre-converted byte array. Use this when you already have the family
     * name as bytes to avoid conversion overhead. Per HBase semantics, this call overrides any
     * previous {@link #addColumn(byte[], byte[])} entries for the same family.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] familyBytes = Bytes.toBytes("userdata");
     * AnyScan scan = AnyScan.create().addFamily(familyBytes);   // returns this scan
     * int count = scan.numFamilies();                           // returns 1
     * }</pre>
     *
     * @param family the column family name in bytes
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code family} is null, empty or longer than 127 bytes
     * @see #addFamily(String)
     */
    public AnyScan addFamily(final byte[] family) throws IllegalArgumentException {
        scan().addFamily(checkFamily(family));

        return this;
    }

    /**
     * Returns the complete family-to-qualifiers mapping for this scan.
     * <p>
     * This method returns the same live map that backs the underlying {@link Scan} &mdash; it is
     * <i>not</i> a defensive copy, so mutating the returned map (or its qualifier sets) directly
     * affects this scan. The map is keyed by column family name (as byte arrays); each value is a
     * {@code NavigableSet} of the specific qualifiers within that family, or {@code null} when all
     * qualifiers in that family are to be scanned.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * Map<byte[], NavigableSet<byte[]>> empty = scan.getFamilyMap();   // returns an empty (non-null) map
     *
     * scan.addColumn("cf", "q");
     * Map<byte[], NavigableSet<byte[]>> map = scan.getFamilyMap();     // returns a map of size 1
     * }</pre>
     *
     * @return the live Map of column families to their qualifier sets; never null
     * @see #addFamily(String)
     * @see #addColumn(String, String)
     */
    public Map<byte[], NavigableSet<byte[]>> getFamilyMap() {
        return scan().getFamilyMap();
    }

    /**
     * Sets the complete family-to-qualifiers mapping for this scan.
     * <p>
     * This advanced method allows setting the entire scan structure in one operation.
     * The provided map should contain column family names as keys and {@link NavigableSet}
     * objects containing the specific qualifiers to scan within each family, or {@code null}
     * (HBase's canonical marker, matching {@link #addFamily(String)}) when all qualifiers in
     * that family are to be scanned (an empty {@code NavigableSet} is also treated by HBase's
     * scanner as scanning all qualifiers in that family).
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Use a byte[]-comparator map so content-equal family keys collide correctly
     * // (a plain HashMap keyed by byte[] would treat equal-content arrays as distinct keys).
     * Map<byte[], NavigableSet<byte[]>> familyMap = new TreeMap<>(Bytes.BYTES_COMPARATOR);
     *
     * // Add specific qualifiers for "info" family
     * NavigableSet<byte[]> infoQualifiers = new TreeSet<>(Bytes.BYTES_COMPARATOR);
     * infoQualifiers.add(Bytes.toBytes("name"));
     * infoQualifiers.add(Bytes.toBytes("email"));
     * familyMap.put(Bytes.toBytes("info"), infoQualifiers);
     *
     * // Add all qualifiers for "data" family (null = all qualifiers, matching addFamily)
     * familyMap.put(Bytes.toBytes("data"), null);
     *
     * AnyScan scan = AnyScan.create().setFamilyMap(familyMap);   // returns this scan
     * int count = scan.numFamilies();                            // returns 2 ("info" and "data")
     *
     * // A null map is rejected fast.
     * AnyScan.create().setFamilyMap((Map<byte[], NavigableSet<byte[]>>) null);   // throws IllegalArgumentException
     * }</pre>
     *
     * <p>The family keys are validated before the wrapped scan retains a reference to the map.
     * Later modifications to this live map must also use valid family names.</p>
     *
     * @param familyMap the complete family-to-qualifiers mapping; must not be {@code null}. It is retained by
     *                  reference, so order it by {@code Bytes.BYTES_COMPARATOR}, as HBase's own family map is: with a
     *                  {@code HashMap} (identity-keyed {@code byte[]}) a later {@code addFamily}/{@code addColumn} adds a
     *                  duplicate family entry, and with a naturally ordered map (a plain {@code new TreeMap<>()}) every
     *                  later {@code addFamily}/{@code addColumn} call throws {@link ClassCastException}
     * @return this {@link AnyScan} instance for method chaining
     * @throws IllegalArgumentException if {@code familyMap} is null or a family key is null, empty or longer than 127 bytes
     * @see #getFamilyMap()
     */
    public AnyScan setFamilyMap(final Map<byte[], NavigableSet<byte[]>> familyMap) throws IllegalArgumentException {
        scan().setFamilyMap(checkFamilyMap(familyMap));

        return this;
    }

    /**
     * Sets a specific time range for a column family.
     * <p>
     * This method allows different time ranges to be applied to different column families
     * within the same scan. Only cells within the specified timestamp range for the given
     * family will be included in the results. This is useful when different column families
     * have different temporal characteristics or when you want to query different time
     * windows for different families.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long yesterday = System.currentTimeMillis() - 86400000;
     * long now = System.currentTimeMillis();
     *
     * AnyScan scan = AnyScan.create()
     *                      .addFamily("recent_data")
     *                      .addFamily("historical_data")
     *                      .setColumnFamilyTimeRange("recent_data", yesterday, now)        // returns this scan
     *                      .setColumnFamilyTimeRange("historical_data", 0, yesterday);     // returns this scan
     *
     * // An inverted range (max < min) is rejected.
     * AnyScan.create().setColumnFamilyTimeRange("cf", 200L, 100L);   // throws IllegalArgumentException
     *
     * // A negative timestamp is also rejected.
     * AnyScan.create().setColumnFamilyTimeRange("cf", -1L, 100L);    // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name, encoded as UTF-8
     * @param minTimestamp the minimum timestamp (inclusive)
     * @param maxTimestamp the maximum timestamp (exclusive)
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code family} is null, empty or longer than 127 bytes,
     *         a timestamp is negative or the upper bound precedes the lower bound
     * @see #setTimeRange(long, long)
     */
    @Override
    public AnyScan setColumnFamilyTimeRange(final String family, final long minTimestamp, final long maxTimestamp) throws IllegalArgumentException {
        return super.setColumnFamilyTimeRange(family, minTimestamp, maxTimestamp);
    }

    /**
     * Sets a specific time range for a column family using byte array identifier.
     * <p>
     * This method provides the same functionality as {@link #setColumnFamilyTimeRange(String, long, long)}
     * but accepts a pre-converted byte array for the family name.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] family = Bytes.toBytes("data");
     * AnyScan scan = AnyScan.create().setColumnFamilyTimeRange(family, 0L, 1000L);   // returns this scan
     *
     * // An inverted range (max < min) is rejected.
     * AnyScan.create().setColumnFamilyTimeRange(family, 200L, 100L);   // throws IllegalArgumentException
     *
     * // A negative timestamp is also rejected.
     * AnyScan.create().setColumnFamilyTimeRange(family, -1L, 100L);    // throws IllegalArgumentException
     * }</pre>
     *
     * @param family the column family name in bytes
     * @param minTimestamp the minimum timestamp (inclusive)
     * @param maxTimestamp the maximum timestamp (exclusive)
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code family} is null, empty or longer than 127 bytes,
     *         a timestamp is negative or the upper bound precedes the lower bound
     * @see #setColumnFamilyTimeRange(String, long, long)
     */
    @Override
    public AnyScan setColumnFamilyTimeRange(final byte[] family, final long minTimestamp, final long maxTimestamp) throws IllegalArgumentException {
        return super.setColumnFamilyTimeRange(family, minTimestamp, maxTimestamp);
    }

    /**
     * Adds a specific column (family:qualifier combination) to this scan.
     * <p>
     * This method allows for precise column selection, scanning only the specified
     * column from the HBase table. This is more efficient than scanning entire families
     * when you only need specific columns. Multiple calls to this method will add
     * additional columns to the scan. Per HBase semantics, this call overrides a previous
     * {@link #addFamily(String)} for the same family: the family is then limited to the
     * qualifiers added.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create()
     *                      .addColumn("userinfo", "name")      // returns this scan
     *                      .addColumn("userinfo", "email")     // returns this scan
     *                      .addColumn("preferences", "theme"); // returns this scan
     * int count = scan.numFamilies();                          // returns 2 ("userinfo" and "preferences")
     * }</pre>
     *
     * @param family the column family name, encoded as UTF-8
     * @param qualifier the column qualifier name; converted to bytes (an empty or {@code null}
     *               qualifier is tolerated)
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code family} is null, empty or longer than 127 bytes
     * @see #addFamily(String)
     * @see #addColumn(byte[], byte[])
     */
    public AnyScan addColumn(final String family, final String qualifier) throws IllegalArgumentException {
        return addColumn(toFamilyQualifierBytes(family), toFamilyQualifierBytes(qualifier));
    }

    /**
     * Adds a specific column using byte array identifiers.
     * <p>
     * This method provides the same functionality as {@link #addColumn(String, String)}
     * but accepts pre-converted byte arrays. Use this when you already have the family
     * and qualifier names as bytes to avoid conversion overhead. Per HBase semantics, this call
     * overrides a previous {@link #addFamily(byte[])} for the same family.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] family = Bytes.toBytes("userinfo");
     * byte[] qualifier = Bytes.toBytes("email");
     * AnyScan scan = AnyScan.create().addColumn(family, qualifier);   // returns this scan
     * int count = scan.numFamilies();                                 // returns 1
     * }</pre>
     *
     * @param family the column family name in bytes
     * @param qualifier the column qualifier name as byte array (an empty or {@code null} array is tolerated)
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code family} is null, empty or longer than 127 bytes
     * @see #addColumn(String, String)
     */
    public AnyScan addColumn(final byte[] family, final byte[] qualifier) throws IllegalArgumentException {
        scan().addColumn(checkFamily(family), qualifier);

        return this;
    }

    /**
     * Returns the time range for this scan operation.
     * <p>
     * The time range specifies which versions of cells to include based on their timestamps:
     * only cells whose timestamp lies in {@code [minStamp, maxStamp)} are returned. By default no
     * time-range filter is applied &mdash; the underlying {@link Scan} returns
     * {@link TimeRange#allTime()}, which covers every timestamp.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * TimeRange def = scan.getTimeRange();   // returns the full default range
     * long min = def.getMin();               // returns 0
     * long max = def.getMax();               // returns Long.MAX_VALUE
     *
     * scan.setTimeRange(100L, 200L);
     * TimeRange tr = scan.getTimeRange();    // min == 100, max == 200
     * }</pre>
     *
     * @return the TimeRange object specifying the minimum and maximum timestamps for this scan
     * @see #setTimeRange(long, long)
     * @see #setTimestamp(long)
     */
    public TimeRange getTimeRange() {
        return scan().getTimeRange();
    }

    /**
     * Sets the time range for this scan to retrieve cells within the specified timestamp range.
     * <p>
     * Only cells with timestamps greater than or equal to minStamp and less than maxStamp
     * will be included in the scan results. This is useful for temporal queries or retrieving
     * historical data within a specific time window.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * long yesterday = System.currentTimeMillis() - 86400000;
     * long now = System.currentTimeMillis();
     * AnyScan scan = AnyScan.create().setTimeRange(yesterday, now);   // returns this scan
     * long min = scan.getTimeRange().getMin();                        // returns yesterday
     *
     * // An inverted range (max < min) is rejected.
     * AnyScan.create().setTimeRange(200L, 100L);   // throws IllegalArgumentException
     *
     * // A negative timestamp is also rejected.
     * AnyScan.create().setTimeRange(-1L, 100L);    // throws IllegalArgumentException
     * }</pre>
     *
     * @param minStamp the minimum timestamp (inclusive)
     * @param maxStamp the maximum timestamp (exclusive)
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if either stamp is negative or {@code maxStamp} is smaller
     *         than {@code minStamp}
     * @see #getTimeRange()
     * @see #setTimestamp(long)
     */
    public AnyScan setTimeRange(final long minStamp, final long maxStamp) throws IllegalArgumentException {
        try {
            scan().setTimeRange(minStamp, maxStamp);
        } catch (final IOException e) {
            throw new IllegalArgumentException(e);
        }

        return this;
    }

    /**
     * Restricts the scan to cells with exactly the specified timestamp.
     *
     * <p>Delegates to {@link Scan#setTimestamp(long)}, which configures the time range as
     * {@code [timestamp, timestamp + 1)} — i.e. only cells stamped with {@code timestamp} are
     * returned. Versions of a column are distinguished by timestamp, so increasing
     * {@link #readVersions(int)} does not widen this exact-timestamp selection.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().setTimestamp(1234567890L);  // returns this scan
     * long min = scan.getTimeRange().getMin();                    // returns 1234567890
     * long max = scan.getTimeRange().getMax();                    // returns 1234567891 (timestamp + 1)
     *
     * // A negative timestamp is rejected.
     * AnyScan.create().setTimestamp(-1L);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param timestamp the exact timestamp to filter cells by
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code timestamp} is negative or equals {@link Long#MAX_VALUE}, causing the
     *         exclusive upper bound to overflow
     * @see #setTimeRange(long, long)
     * @see #readVersions(int)
     */
    public AnyScan setTimestamp(final long timestamp) throws IllegalArgumentException {
        scan().setTimestamp(timestamp);
        return this;
    }

    /**
     * Returns whether the start row is included in this scan.
     * <p>
     * By default, the start row is inclusive, meaning if a row exactly matches
     * the start row key, it will be included in the scan results. This method
     * returns the current inclusion setting for the start row.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean def = scan.includeStartRow();   // returns true (inclusive by default)
     *
     * scan.withStartRow("a", false);
     * boolean excl = scan.includeStartRow();  // returns false
     * }</pre>
     *
     * @return {@code true} if the start row is included in the scan, {@code false} otherwise
     * @see #withStartRow(Object, boolean)
     * @see #getStartRow()
     */
    public boolean includeStartRow() {
        return scan().includeStartRow();
    }

    /**
     * Returns the start row key for this scan.
     * <p>
     * The start row is the lower bound for a forward scan and the upper bound for a reversed
     * scan. {@link #includeStartRow()} determines whether the key itself is eligible.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * byte[] def = scan.getStartRow();   // returns an empty (length 0) array
     *
     * scan.withStartRow("a");
     * byte[] sr = scan.getStartRow();    // returns the bytes of "a"
     * }</pre>
     *
     * @return the start row key as a byte array; empty for an unbounded start ({@code null} only if a
     *         {@code null} row was set directly on the wrapped {@link Scan})
     * @see #withStartRow(Object)
     * @see #includeStartRow()
     */
    public byte[] getStartRow() {
        return scan().getStartRow();
    }

    /**
     * Sets the start row for the scan; the start row itself is included in the scan (inclusive).
     * <p>
     * If the row is absent, scanning starts at the next greater key for a forward scan
     * or the next smaller key for a reversed scan.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().withStartRow("user_100");   // returns this scan
     * byte[] sr = scan.getStartRow();                             // returns the bytes of "user_100"
     * boolean incl = scan.includeStartRow();                      // returns true (inclusive)
     *
     * // An empty byte[] start row is tolerated (resets to an open lower bound).
     * AnyScan empty = AnyScan.create().withStartRow(new byte[0]);   // no exception
     * int len = empty.getStartRow().length;                         // returns 0
     * }</pre>
     *
     * @param startRow the row key to start scanning from (inclusive); may be {@code null}, which is
     *                 stored as the empty row and leaves the start of the scan unbounded
     *                 ({@link #getStartRow()} then returns an empty array)
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code startRow} is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (see {@link HBaseExecutor}), or the converted {@code startRow} exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code startRow} to bytes invokes a failing string conversion
     * @see #withStartRow(Object, boolean)
     * @see #includeStartRow()
     */
    public AnyScan withStartRow(final Object startRow) throws IllegalArgumentException, RuntimeException {
        return withStartRow(startRow, true);
    }

    /**
     * Sets the start row for the scan with explicit inclusive/exclusive behavior.
     * <p>
     * This method allows fine-grained control over whether the start row itself
     * is included in the scan results. By default (when using {@link #withStartRow(Object)}),
     * the start row is inclusive.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Exclude the start row itself
     * AnyScan scan = AnyScan.create().withStartRow("user_100", false);   // returns this scan
     * byte[] sr = scan.getStartRow();                                    // returns the bytes of "user_100"
     * boolean incl = scan.includeStartRow();                             // returns false (exclusive)
     * }</pre>
     *
     * @param startRow the row key to start scanning from; may be {@code null}, which is stored as the
     *                 empty row and leaves the start of the scan unbounded
     * @param inclusive {@code true} to include the start row, {@code false} to exclude it
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code startRow} is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (see {@link HBaseExecutor}), or the converted {@code startRow} exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code startRow} to bytes invokes a failing string conversion
     * @see #withStartRow(Object)
     * @see #includeStartRow()
     */
    public AnyScan withStartRow(final Object startRow, final boolean inclusive) throws IllegalArgumentException, RuntimeException {
        scan().withStartRow(toRowBoundBytes(startRow, HConstants.EMPTY_START_ROW), inclusive);
        clearPrefix();

        return this;
    }

    /**
     * Returns whether the stop row is included in this scan.
     * <p>
     * By default, the stop row is exclusive, meaning if a row exactly matches
     * the stop row key, it will not be included in the scan results. This method
     * returns the current inclusion setting for the stop row.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean def = scan.includeStopRow();   // returns false (exclusive by default)
     *
     * scan.withStopRow("z", true);
     * boolean incl = scan.includeStopRow();  // returns true
     * }</pre>
     *
     * @return {@code true} if the stop row is included in the scan, {@code false} otherwise
     * @see #withStopRow(Object, boolean)
     * @see #getStopRow()
     */
    public boolean includeStopRow() {
        return scan().includeStopRow();
    }

    /**
     * Returns the stop row key for this scan.
     * <p>
     * The stop row is the upper bound for a forward scan and the lower bound for a reversed
     * scan. {@link #includeStopRow()} determines whether the key itself is eligible.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * byte[] def = scan.getStopRow();   // returns an empty (length 0) array
     *
     * scan.withStopRow("z");
     * byte[] sr = scan.getStopRow();    // returns the bytes of "z"
     * }</pre>
     *
     * @return the stop row key as a byte array; empty for an unbounded stop ({@code null} only if a
     *         {@code null} row was set directly on the wrapped {@link Scan})
     * @see #withStopRow(Object)
     * @see #includeStopRow()
     */
    public byte[] getStopRow() {
        return scan().getStopRow();
    }

    /**
     * Sets the stop row for the scan; the stop row itself is excluded from the scan (exclusive).
     * <p>
     * A forward scan visits only keys smaller than the stop row. A reversed scan visits only
     * keys greater than the stop row. An empty stop row leaves this end of the scan unbounded.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().withStopRow("user_999");   // returns this scan
     * byte[] sr = scan.getStopRow();                             // returns the bytes of "user_999"
     * boolean incl = scan.includeStopRow();                      // returns false (exclusive)
     * }</pre>
     *
     * @param stopRow the row key to stop scanning before (exclusive); may be {@code null}, which is
     *                stored as the empty row and leaves the end of the scan unbounded
     *                ({@link #getStopRow()} then returns an empty array)
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code stopRow} is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (see {@link HBaseExecutor}), or the converted {@code stopRow} exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code stopRow} to bytes invokes a failing string conversion
     * @see #withStopRow(Object, boolean)
     * @see #includeStopRow()
     */
    public AnyScan withStopRow(final Object stopRow) throws IllegalArgumentException, RuntimeException {
        return withStopRow(stopRow, false);
    }

    /**
     * Sets the stop row for the scan with explicit inclusive/exclusive behavior.
     * <p>
     * This method allows fine-grained control over whether the stop row itself
     * is included in the scan results. By default (when using {@link #withStopRow(Object)}),
     * the stop row is exclusive.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Include the stop row itself
     * AnyScan scan = AnyScan.create().withStopRow("user_999", true);   // returns this scan
     * byte[] sr = scan.getStopRow();                                   // returns the bytes of "user_999"
     * boolean incl = scan.includeStopRow();                            // returns true (inclusive)
     * }</pre>
     *
     * @param stopRow the row key to stop scanning at; may be {@code null}, which is stored as the
     *                empty row and leaves the end of the scan unbounded
     * @param inclusive {@code true} to include the stop row, {@code false} to exclude it
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code stopRow} is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (see {@link HBaseExecutor}), or the converted {@code stopRow} exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code stopRow} to bytes invokes a failing string conversion
     * @see #withStopRow(Object)
     * @see #includeStopRow()
     */
    public AnyScan withStopRow(final Object stopRow, final boolean inclusive) throws IllegalArgumentException, RuntimeException {
        scan().withStopRow(toRowBoundBytes(stopRow, HConstants.EMPTY_END_ROW), inclusive);
        clearPrefix();

        return this;
    }

    /**
     * Alias for {@link #setStartStopRowForPrefixScan(Object)}. No server-side filter is installed.
     *
     * @param rowPrefix the row prefix; converted to bytes via {@link HBaseExecutor}.
     *                  May be {@code null}, an empty value wrapper (such as {@code Optional.empty()},
     *                  {@code Nullable.empty()}, or {@code Holder.of(null)}), or an empty prefix
     *                  ({@code ""} / {@code new byte[0]}), in which case both start and stop rows are
     *                  reset to the empty (unbounded) row keys
     * @return this {@link AnyScan} instance for method chaining
     * @throws IllegalArgumentException if {@code rowPrefix} is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (see {@link HBaseExecutor}), or the converted {@code rowPrefix} exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowPrefix} to bytes invokes a failing string conversion
     * @deprecated Since HBase 2.5.0, scheduled for removal in 4.0.0. The name is misleading because
     *             no {@link Filter} is used. Use {@link #setStartStopRowForPrefixScan(Object)} instead.
     */
    @Deprecated
    public AnyScan setRowPrefixFilter(final Object rowPrefix) throws IllegalArgumentException, RuntimeException {
        return setStartStopRowForPrefixScan(rowPrefix);
    }

    /**
     * Sets the start and stop rows to scan every row whose key begins with the given prefix.
     *
     * <p>Replaces both bounds with the half-open range from the prefix (inclusive) to its
     * lexicographic successor (exclusive). The upper end is unbounded when every prefix byte
     * is {@code 0xFF}. No server-side filter is installed.</p>
     *
     * <p>Calling {@link #setReversed(boolean)} before or after this method selects the same rows
     * in the requested order. Setting either bound explicitly disables automatic reordering.
     * A prefix set directly on the underlying {@link Scan} is treated as explicit bounds.</p>
     *
     * <pre>{@code
     * AnyScan scan = AnyScan.create().setStartStopRowForPrefixScan("user_");
     * // Forward from "user_" inclusive to "user`" exclusive.
     * scan.setReversed(true);
     * // Backward from "user`" exclusive to "user_" inclusive.
     * }</pre>
     *
     * @param rowPrefix the row key prefix; passed through {@link HBaseExecutor} (a {@code byte[]} input is returned as-is).
     *                  May be {@code null}, an empty value wrapper (such as {@code Optional.empty()},
     *                  {@code Nullable.empty()}, or {@code Holder.of(null)}), or an empty prefix
     *                  ({@code ""} / {@code new byte[0]}), in which case the start and stop rows are reset to the
     *                  empty (unbounded) row keys
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code rowPrefix} is an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (see {@link HBaseExecutor}), or the converted {@code rowPrefix} exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowPrefix} to bytes invokes a failing string conversion
     * @see Scan#setStartStopRowForPrefixScan(byte[])
     */
    public AnyScan setStartStopRowForPrefixScan(final Object rowPrefix) throws IllegalArgumentException, RuntimeException {
        final Scan scan = scan();
        scan.setStartStopRowForPrefixScan(toRowKeyBytes(rowPrefix));

        if (scan.getStartRow().length == 0) {
            clearPrefix();
        } else {
            prefixLower = scan.getStartRow();
            prefixUpper = scan.getStopRow();

            if (scan.isReversed()) {
                applyPrefixBounds(scan, true);
            }
        }

        return this;
    }

    private void clearPrefix() {
        prefixLower = null;
        prefixUpper = null;
    }

    private void applyPrefixBounds(final Scan scan, final boolean reversed) {
        // HBase always computes a forward range. Move inclusivity with each key, except that an
        // empty upper bound denotes the end of the table and uses the default open start row.
        if (reversed) {
            scan.withStartRow(prefixUpper, prefixUpper.length == 0).withStopRow(prefixLower, true);
        } else {
            scan.withStartRow(prefixLower, true).withStopRow(prefixUpper, false);
        }
    }

    /**
     * Returns the maximum number of versions to retrieve for each column.
     * <p>
     * HBase stores multiple versions of each cell value. This setting controls
     * how many historical versions will be returned. The default is 1 (only the
     * latest version). A value of Integer.MAX_VALUE indicates that all available
     * versions should be retrieved.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * int def = scan.getMaxVersions();   // returns 1 (latest version only)
     *
     * scan.readVersions(5);
     * int five = scan.getMaxVersions();  // returns 5
     *
     * scan.readAllVersions();
     * int all = scan.getMaxVersions();   // returns Integer.MAX_VALUE
     * }</pre>
     *
     * @return the maximum number of versions to retrieve per column
     * @see #readVersions(int)
     * @see #readAllVersions()
     */
    public int getMaxVersions() {
        return scan().getMaxVersions();
    }

    /**
     * Sets the maximum number of versions to retrieve for each column.
     * <p>
     * By default, HBase returns only the latest version of each cell. Use this method
     * to retrieve multiple historical versions. Each version has a timestamp indicating
     * when it was written.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().readVersions(5);   // returns this scan (last 5 versions)
     * int max = scan.getMaxVersions();                   // returns 5
     *
     * // Edge: a non-positive version count is rejected.
     * AnyScan.create().readVersions(0);                  // throws IllegalArgumentException
     * }</pre>
     *
     * @param maxVersions the maximum number of versions to retrieve per column (must be positive)
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code maxVersions} is less than 1
     * @see #readAllVersions()
     * @see #getMaxVersions()
     */
    public AnyScan readVersions(final int maxVersions) throws IllegalArgumentException {
        if (maxVersions <= 0) {
            throw new IllegalArgumentException("maxVersions must be positive");
        }

        scan().readVersions(maxVersions);

        return this;
    }

    /**
     * Configures the scan to retrieve all available versions for each column.
     * <p>
     * This is equivalent to calling {@code readVersions(Integer.MAX_VALUE)}.
     * Use with caution as this may return a large amount of data if many versions exist.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().readAllVersions();   // returns this scan
     * int max = scan.getMaxVersions();                     // returns Integer.MAX_VALUE
     * }</pre>
     *
     * @return this AnyScan instance for method chaining
     * @see #readVersions(int)
     */
    public AnyScan readAllVersions() {
        scan().readAllVersions();

        return this;
    }

    /**
     * Returns the maximum number of cells placed in each result for this scan.
     * <p>
     * A positive batch size can split a wide row across multiple {@code Result} objects returned
     * by {@code ResultScanner.next()}. This is different from caching, which caps the number of
     * rows fetched from the server per scanner request.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * int def = scan.getBatch();   // returns -1 (no batch limit by default)
     *
     * scan.setBatch(100);
     * int batch = scan.getBatch(); // returns 100
     * }</pre>
     *
     * @return the current batch size
     * @see #setBatch(int)
     * @see #getCaching()
     */
    public int getBatch() {
        return scan().getBatch();
    }

    /**
     * Sets the maximum number of cells in each result for this scan operation.
     * <p>
     * A positive value splits rows containing more cells across multiple {@code Result} objects.
     * Callers can use {@code Result.mayHaveMoreCellsInRow()} to recognize such fragments. This
     * setting is incompatible with a filter whose {@link Filter#hasFilterRow()} returns true: with such
     * a filter set, this method throws for any value (including {@code -1}), and once a positive batch is
     * set, {@link #setFilter(Filter)} rejects such a filter with {@link IncompatibleFilterException}.
     * A value of {@code -1} means no explicit batch limit (the default).
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().setBatch(100);   // returns this scan (max 100 cells per Result)
     * int batch = scan.getBatch();                     // returns 100
     *
     * // -1 means unlimited (the default).
     * AnyScan unlimited = AnyScan.create().setBatch(-1);
     * int b = unlimited.getBatch();  // returns -1
     * }</pre>
     *
     * @param batch the maximum number of cells in each result; {@code -1} removes the explicit limit
     * @return this AnyScan instance for method chaining
     * @throws IncompatibleFilterException if a filter is set whose {@link Filter#hasFilterRow()} returns {@code true}
     *         (it requires whole-row processing)
     * @see #getBatch()
     * @see #setCaching(int)
     */
    public AnyScan setBatch(final int batch) throws IncompatibleFilterException {
        scan().setBatch(batch);

        return this;
    }

    /**
     * Returns the maximum number of results to return per column family.
     * <p>
     * This setting limits how many cells are returned for each column family,
     * which can be useful for controlling result set size.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * int def = scan.getMaxResultsPerColumnFamily();   // returns -1 (no limit)
     *
     * scan.setMaxResultsPerColumnFamily(10);
     * int limit = scan.getMaxResultsPerColumnFamily(); // returns 10
     * }</pre>
     *
     * @return the maximum number of results per column family, or -1 if no limit is set
     * @see #setMaxResultsPerColumnFamily(int)
     */
    public int getMaxResultsPerColumnFamily() {
        return scan().getMaxResultsPerColumnFamily();
    }

    /**
     * Sets the maximum number of results to return per column family.
     * <p>
     * This setting limits how many cells are returned for each column family within a row.
     * Setting this can help reduce the amount of data transferred and improve performance
     * when you only need a subset of columns from large column families.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Limit each family to 10 cells/qualifiers, one version each
     * AnyScan scan = AnyScan.create()
     *                      .setMaxResultsPerColumnFamily(10)   // returns this scan
     *                      .readVersions(1);
     * int limit = scan.getMaxResultsPerColumnFamily();   // returns 10
     *
     * // Skip the first 10 cells and return cells 11 through 20 in each family.
     * AnyScan paginatedScan = AnyScan.create()
     *                                .setRowOffsetPerColumnFamily(10)
     *                                .setMaxResultsPerColumnFamily(10);
     * }</pre>
     *
     * @param limit the maximum number of results per column family
     * @return this AnyScan instance for method chaining
     * @see #getMaxResultsPerColumnFamily()
     * @see #setRowOffsetPerColumnFamily(int)
     */
    public AnyScan setMaxResultsPerColumnFamily(final int limit) {
        scan().setMaxResultsPerColumnFamily(limit);

        return this;
    }

    /**
     * Returns the row offset per column family.
     * <p>
     * This offset specifies how many cells to skip at the beginning of each
     * column family before returning results.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * int def = scan.getRowOffsetPerColumnFamily();   // returns 0 (no offset)
     *
     * scan.setRowOffsetPerColumnFamily(20);
     * int offset = scan.getRowOffsetPerColumnFamily(); // returns 20
     * }</pre>
     *
     * @return the current row offset per column family, or 0 if no offset is set
     * @see #setRowOffsetPerColumnFamily(int)
     */
    public int getRowOffsetPerColumnFamily() {
        return scan().getRowOffsetPerColumnFamily();
    }

    /**
     * Sets the row offset per column family.
     * <p>
     * This setting specifies how many cells to skip at the beginning of each column family.
     * Combined with {@link #setMaxResultsPerColumnFamily(int)}, this enables pagination
     * within column families.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Skip first 20 columns and get next 10 from each family
     * AnyScan scan = AnyScan.create()
     *                      .setRowOffsetPerColumnFamily(20)   // returns this scan
     *                      .setMaxResultsPerColumnFamily(10);
     * int offset = scan.getRowOffsetPerColumnFamily();   // returns 20
     *
     * // Pagination logic
     * int pageSize = 10;
     * int pageNumber = 3;
     * AnyScan pageThree = AnyScan.create()
     *                            .setRowOffsetPerColumnFamily((pageNumber - 1) * pageSize)   // skips 20 cells
     *                            .setMaxResultsPerColumnFamily(pageSize);
     * }</pre>
     *
     * @param offset the number of cells to skip per column family (a negative value is stored as-is
     *               by this HBase version, with no validation)
     * @return this AnyScan instance for method chaining
     * @see #getRowOffsetPerColumnFamily()
     * @see #setMaxResultsPerColumnFamily(int)
     */
    public AnyScan setRowOffsetPerColumnFamily(final int offset) {
        scan().setRowOffsetPerColumnFamily(offset);

        return this;
    }

    /**
     * Returns the caching size for this scan operation.
     * <p>
     * Caching caps how many rows one scanner request fetches from the server.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * int def = scan.getCaching();   // returns -1 (the client's configured default is used)
     *
     * scan.setCaching(1000);
     * int caching = scan.getCaching(); // returns 1000
     * }</pre>
     *
     * @return the current caching size (number of rows); a non-positive value (the default is {@code -1}) means the
     *         client's configured default is used
     * @see #setCaching(int)
     * @see #getBatch()
     */
    public int getCaching() {
        return scan().getCaching();
    }

    /**
     * Sets the caching size for this scan operation.
     * <p>
     * Caching caps how many rows a single RPC call fetches from the server. Unless the client is configured
     * otherwise, it is unbounded ({@link HConstants#DEFAULT_HBASE_CLIENT_SCANNER_CACHING}) and a response is limited
     * only by its size, see {@link #setMaxResultSize(long)}. A smaller value reduces client memory and the time between
     * scanner calls when few rows are needed or each row is slow to process. Raising it does not
     * help once the size limit fills the response.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().setCaching(1000);   // returns this scan (fetch at most 1000 rows at a time)
     * int caching = scan.getCaching();                    // returns 1000
     * }</pre>
     *
     * @param caching the maximum number of rows to fetch per RPC call; a non-positive value (the default is {@code -1}) uses the
     *                client's configured default
     * @return this AnyScan instance for method chaining
     * @see #getCaching()
     * @see #setBatch(int)
     */
    public AnyScan setCaching(final int caching) {
        scan().setCaching(caching);

        return this;
    }

    /**
     * Returns whether block caching is enabled for this scan.
     * <p>
     * Block caching stores frequently accessed data blocks in memory to improve
     * read performance. For full table scans, you may want to disable this to
     * avoid evicting frequently-used blocks from the cache.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean def = scan.getCacheBlocks();   // returns true (enabled by default)
     *
     * scan.setCacheBlocks(false);
     * boolean off = scan.getCacheBlocks();   // returns false
     * }</pre>
     *
     * @return {@code true} if block caching is enabled, {@code false} otherwise
     * @see #setCacheBlocks(boolean)
     */
    public boolean getCacheBlocks() { // NOSONAR
        return scan().getCacheBlocks();
    }

    /**
     * Sets whether to cache blocks for this scan operation.
     * <p>
     * Block caching can improve performance for repeated scans of the same data,
     * but for one-time full table scans, it's often better to disable caching
     * to avoid polluting the block cache and evicting more frequently-used data.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Disable caching for a full table scan
     * AnyScan scan = AnyScan.create().setCacheBlocks(false);   // returns this scan
     * boolean enabled = scan.getCacheBlocks();                 // returns false
     * }</pre>
     *
     * @param cacheBlocks {@code true} to enable block caching, {@code false} to disable
     * @return this AnyScan instance for method chaining
     * @see #getCacheBlocks()
     */
    public AnyScan setCacheBlocks(final boolean cacheBlocks) {
        scan().setCacheBlocks(cacheBlocks);

        return this;
    }

    /**
     * Returns the maximum result size in bytes for this scan.
     * <p>
     * This is the configured response-size setting for an RPC, not a bound on the size of a complete
     * row returned to the application. With neither batching nor partial results enabled, the client
     * can accumulate fragments from multiple RPCs before returning a row.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * long def = scan.getMaxResultSize();   // returns -1 (no explicit limit)
     *
     * scan.setMaxResultSize(1048576L);
     * long size = scan.getMaxResultSize();  // returns 1048576
     * }</pre>
     *
     * @return the configured response size in bytes; a non-positive value (the default is {@code -1}) means the client's
     *         configured default is used
     * @see #setMaxResultSize(long)
     */
    public long getMaxResultSize() {
        return scan().getMaxResultSize();
    }

    /**
     * Sets the maximum result size in bytes for this scan.
     * <p>
     * This setting controls the requested response size per RPC. It does not bound the memory required
     * for a whole row: by default, the client combines partial responses until a complete row is available.
     * For wide rows, consider {@link #setBatch(int)} or {@link #setAllowPartialResults(boolean)} and consume
     * the resulting row fragments incrementally.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Limit result size to 10MB per RPC call
     * AnyScan scan = AnyScan.create()
     *                      .setMaxResultSize(10 * 1024 * 1024);   // returns this scan
     * long size = scan.getMaxResultSize();                        // returns 10485760
     *
     * // For tables with large rows, use smaller result size
     * AnyScan safeScan = AnyScan.create()
     *                           .setMaxResultSize(5 * 1024 * 1024)
     *                           .setCaching(100);
     * }</pre>
     *
     * @param maxResultSize the requested response size in bytes; {@code -1} (or any other non-positive value) uses the
     *                      client's configured default
     * @return this AnyScan instance for method chaining
     * @see #getMaxResultSize()
     * @see #setBatch(int)
     * @see #setAllowPartialResults(boolean)
     */
    public AnyScan setMaxResultSize(final long maxResultSize) {
        scan().setMaxResultSize(maxResultSize);

        return this;
    }

    /**
     * Returns the maximum number of rows to return from this scan.
     * <p>
     * This limit caps the total number of rows that will be returned by the scan,
     * regardless of how many rows match the scan criteria.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * int def = scan.getLimit();   // returns -1 (no limit)
     *
     * scan.setLimit(100);
     * int limit = scan.getLimit(); // returns 100
     * }</pre>
     *
     * @return the maximum number of rows to return
     * @see #setLimit(int)
     * @see #setOneRowLimit()
     */
    public int getLimit() {
        return scan().getLimit();
    }

    /**
     * Sets the maximum number of rows to return from this scan.
     * <p>
     * This method limits the total number of rows returned by the scan, which can
     * improve performance when you only need the first N matching rows. The scan
     * will automatically close after returning this many rows.
     * </p>
     *
     * <p>Only a positive limit bounds the scan: HBase sends no row limit to the server for {@code 0} or a
     * negative value (the default {@code -1} means no limit). {@code 0} does not mean "no rows" either: HBase's
     * synchronous scanner, which {@link HBaseExecutor} uses, then returns only the rows of its first server
     * response (none or many, up to the caching and maximum-result-size bounds) and closes.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().setLimit(100);   // returns this scan (at most 100 rows)
     * int limit = scan.getLimit();                     // returns 100
     *
     * // A limit of 0 is stored as-is; this wrapper performs no range validation, and 0 is not "no rows".
     * AnyScan zeroLimit = AnyScan.create().setLimit(0);
     * int zero = zeroLimit.getLimit();   // returns 0
     * }</pre>
     *
     * @param limit the maximum number of rows to return; only a positive value limits the scan
     * @return this AnyScan instance for method chaining
     * @see #getLimit()
     * @see #setOneRowLimit()
     */
    public AnyScan setLimit(final int limit) {
        scan().setLimit(limit);

        return this;
    }

    /**
     * Configures the scan to return at most one row.
     * <p>
     * This is a convenience method equivalent to calling {@code setLimit(1)} and
     * {@code setReadType(ReadType.PREAD)}. It's useful when you know you only need a single row
     * and want to optimize the scan accordingly.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().setOneRowLimit();   // returns this scan
     * int limit = scan.getLimit();                        // returns 1
     * }</pre>
     *
     * @return this AnyScan instance for method chaining
     * @see #setLimit(int)
     */
    public AnyScan setOneRowLimit() {
        scan().setOneRowLimit();

        return this;
    }

    /**
     * Returns whether a {@link Filter} has been set for this scan.
     *
     * <p>Filters allow for server-side filtering of rows and columns, reducing the amount of data
     * transferred to the client. The filter itself is configured via {@link #setFilter(Filter)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean none = scan.hasFilter();   // returns false
     *
     * scan.setFilter(new PrefixFilter(Bytes.toBytes("user_")));
     * boolean has = scan.hasFilter();    // returns true
     * }</pre>
     *
     * @return {@code true} if a filter has been set, {@code false} otherwise
     * @see #setFilter(Filter)
     */
    public boolean hasFilter() {
        return scan().hasFilter();
    }

    /**
     * Returns whether this scan will proceed in reverse (descending) row-key order.
     *
     * <p>In a reversed scan the start row is interpreted as the higher bound and the stop row as
     * the lower bound; the scanner walks rows from high keys to low keys. This can be useful for
     * retrieving the most recent data first in time-series applications keyed by ascending time.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean def = scan.isReversed();   // returns false (forward scan)
     *
     * scan.setReversed(true);
     * boolean rev = scan.isReversed();   // returns true
     * }</pre>
     *
     * @return {@code true} if the scan is reversed, {@code false} otherwise
     * @see #setReversed(boolean)
     */
    public boolean isReversed() {
        return scan().isReversed();
    }

    /**
     * Sets whether this scan should proceed in reverse (descending) row-key order.
     *
     * <p>For explicit bounds, supply the upper key as the start and the lower key as the stop.
     * For a range set through {@link #setStartStopRowForPrefixScan(Object)}, this method
     * reorders the generated bounds while preserving the set of matching keys.</p>
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Reversed: start at the high key (Dec 31), stop before the low key (Jan 01).
     * AnyScan scan = AnyScan.create()
     *                      .withStartRow("2024-12-31")
     *                      .withStopRow("2024-01-01")
     *                      .setReversed(true);   // returns this scan
     * boolean rev = scan.isReversed();           // returns true
     * }</pre>
     *
     * @param reversed {@code true} to scan in reverse order, {@code false} for normal order
     * @return this {@link AnyScan} instance for method chaining
     * @see #isReversed()
     */
    public AnyScan setReversed(final boolean reversed) {
        final Scan scan = scan();

        if (prefixLower != null) {
            // val() exposes a mutable Scan. Only reorder the exact bounds and flags we generated.
            final boolean forwardRange = scan.getStartRow() == prefixLower && scan.getStopRow() == prefixUpper && scan.includeStartRow()
                    && !scan.includeStopRow();
            final boolean reverseRange = scan.getStartRow() == prefixUpper && scan.getStopRow() == prefixLower
                    && scan.includeStartRow() == (prefixUpper.length == 0) && scan.includeStopRow();

            if (!forwardRange && !reverseRange) {
                clearPrefix();
            } else if (reversed != reverseRange) {
                applyPrefixBounds(scan, reversed);
            }
        }

        scan.setReversed(reversed);

        return this;
    }

    /**
     * Returns whether partial results are allowed for this scan.
     * <p>
     * When enabled, the server may return partial results (rows split across multiple
     * responses) to better manage memory and prevent timeouts for rows with many columns.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean def = scan.getAllowPartialResults();   // returns false (disabled by default)
     *
     * scan.setAllowPartialResults(true);
     * boolean allowed = scan.getAllowPartialResults(); // returns true
     * }</pre>
     *
     * @return {@code true} if partial results are allowed, {@code false} otherwise
     * @see #setAllowPartialResults(boolean)
     */
    public boolean getAllowPartialResults() { // NOSONAR
        return scan().getAllowPartialResults();
    }

    /**
     * Sets whether to allow partial results for this scan.
     * <p>
     * When set to true, HBase may split large rows across multiple Result objects
     * to avoid memory issues and timeouts. This is useful for rows with many columns
     * or large cell values. You'll need to handle reassembling the partial results
     * in your application code.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Enable partial results for tables with very wide rows
     * AnyScan scan = AnyScan.create()
     *                      .addFamily("wideFamily")
     *                      .setAllowPartialResults(true);   // returns this scan
     * boolean allowed = scan.getAllowPartialResults();      // returns true
     *
     * // Process partial results
     * try (ResultScanner scanner = table.getScanner(scan.val())) {
     *     for (Result result : scanner) {
     *         // Check result.mayHaveMoreCellsInRow() before treating the row as complete.
     *     }
     * }
     * }</pre>
     *
     * @param allowPartialResults {@code true} to allow partial results, {@code false} otherwise
     * @return this AnyScan instance for method chaining
     * @see #getAllowPartialResults()
     */
    public AnyScan setAllowPartialResults(final boolean allowPartialResults) {
        scan().setAllowPartialResults(allowPartialResults);

        return this;
    }

    /**
     * Returns whether this is a raw scan that includes delete markers.
     * <p>
     * Raw scans include all data including cells marked for deletion (tombstones).
     * This is primarily useful for debugging or implementing custom compaction logic.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean def = scan.isRaw();   // returns false (normal scan)
     *
     * scan.setRaw(true);
     * boolean raw = scan.isRaw();    // returns true
     * }</pre>
     *
     * @return {@code true} if this is a raw scan, {@code false} otherwise
     * @throws IllegalArgumentException if the corresponding stored boolean attribute is not exactly one byte
     * @see #setRaw(boolean)
     */
    public boolean isRaw() throws IllegalArgumentException {
        return scan().isRaw();
    }

    /**
     * Sets whether this should be a raw scan that includes delete markers.
     * <p>
     * Raw scans expose delete markers and deleted cells that HBase has retained. Request entire
     * families, as HBase rejects a raw scan that specifies individual qualifiers.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Raw scan to see deleted cells (for debugging)
     * AnyScan rawScan = AnyScan.create()
     *                          .addFamily("data")
     *                          .setRaw(true)            // returns this scan
     *                          .readAllVersions();
     * boolean raw = rawScan.isRaw();   // returns true
     *
     * try (ResultScanner scanner = table.getScanner(rawScan.val())) {
     *     for (Result result : scanner) {
     *         for (Cell cell : result.rawCells()) {
     *             // Inspect cells including tombstones that have not been garbage-collected.
     *         }
     *     }
     * }
     * }</pre>
     *
     * @param raw {@code true} for a raw scan, {@code false} for a normal scan
     * @return this AnyScan instance for method chaining
     * @see #isRaw()
     */
    public AnyScan setRaw(final boolean raw) {
        scan().setRaw(raw);

        return this;
    }

    /**
     * Returns whether scan metrics collection is enabled for this scan.
     * <p>
     * When enabled, HBase collects detailed performance metrics about the scan
     * operation, which can be useful for monitoring and performance tuning.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean def = scan.isScanMetricsEnabled();   // returns false (disabled by default)
     *
     * scan.setScanMetricsEnabled(true);
     * boolean on = scan.isScanMetricsEnabled();     // returns true
     * }</pre>
     *
     * @return {@code true} if scan metrics are enabled, {@code false} otherwise
     * @throws IllegalArgumentException if the corresponding stored boolean attribute is not exactly one byte
     * @see #setScanMetricsEnabled(boolean)
     */
    public boolean isScanMetricsEnabled() throws IllegalArgumentException {
        return scan().isScanMetricsEnabled();
    }

    /**
     * Sets whether to collect scan metrics for this scan operation.
     * <p>
     * When enabled, HBase will collect detailed metrics about the scan's performance,
     * including the number of regions scanned, bytes transferred, RPC calls made, etc.
     * Read them from {@code ResultScanner.getScanMetrics()} after the scan completes. {@link HBaseExecutor}'s
     * {@code scan} methods hide the scanner; after such a scan has been closed, use the deprecated
     * {@link Scan#getScanMetrics()} of {@link #val()} instead.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().setScanMetricsEnabled(true);   // returns this scan
     * boolean on = scan.isScanMetricsEnabled();                      // returns true
     * // After scanning, retrieve metrics from ResultScanner
     * }</pre>
     *
     * @param enabled {@code true} to enable metrics collection, {@code false} to disable it (disabling
     *        also turns off {@linkplain #setEnableScanMetricsByRegion(boolean) per-region metrics})
     * @return this AnyScan instance for method chaining
     * @see #isScanMetricsEnabled()
     */
    public AnyScan setScanMetricsEnabled(final boolean enabled) {
        scan().setScanMetricsEnabled(enabled);

        return this;
    }

    /**
     * Returns whether scan metrics are also collected separately for each region.
     *
     * @return {@code true} if per-region scan metrics are enabled, {@code false} (the default) otherwise
     * @throws IllegalArgumentException if the corresponding stored boolean attribute is not exactly one byte
     * @see #setEnableScanMetricsByRegion(boolean)
     */
    public boolean isScanMetricsByRegionEnabled() throws IllegalArgumentException {
        return scan().isScanMetricsByRegionEnabled();
    }

    /**
     * Sets whether to collect scan metrics separately for each region.
     *
     * <p>Enabling them also {@linkplain #setScanMetricsEnabled(boolean) enables scan metrics}. Disabling them leaves
     * the overall scan metrics as they are. The per-region values are available only from
     * {@code ResultScanner.getScanMetrics()}. HBase does not collect them for a
     * {@link Consistency#TIMELINE} scan.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().setEnableScanMetricsByRegion(true);   // returns this scan
     * boolean byRegion = scan.isScanMetricsByRegionEnabled();               // returns true
     * boolean overall = scan.isScanMetricsEnabled();                        // returns true
     * }</pre>
     *
     * @param enabled {@code true} to enable per-region scan metrics, {@code false} to disable them
     * @return this AnyScan instance for method chaining
     * @see #isScanMetricsByRegionEnabled()
     */
    public AnyScan setEnableScanMetricsByRegion(final boolean enabled) {
        scan().setEnableScanMetricsByRegion(enabled);

        return this;
    }

    /**
     * Returns whether asynchronous prefetching is enabled for this scan.
     * <p>
     * Async prefetching allows the client to fetch the next batch of rows in the background
     * while processing the current batch, which can improve throughput for large scans.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * Boolean def = scan.isAsyncPrefetch();   // returns null (not explicitly set)
     *
     * scan.setAsyncPrefetch(true);
     * Boolean on = scan.isAsyncPrefetch();    // returns Boolean.TRUE
     * }</pre>
     *
     * @return {@code true} if async prefetch is enabled, {@code false} if disabled, or {@code null} if not set (the
     *         connection's {@code hbase.client.scanner.async.prefetch} setting, {@code false} by default, then applies)
     * @see #setAsyncPrefetch(boolean)
     */
    public Boolean isAsyncPrefetch() {
        return scan().isAsyncPrefetch();
    }

    /**
     * Sets whether to enable asynchronous prefetching for this scan.
     * <p>
     * When enabled, the client will asynchronously fetch the next batch of scan results
     * in the background while you're processing the current batch. This can significantly
     * improve throughput for large table scans by overlapping computation and I/O. HBase's synchronous
     * client ignores this setting for a {@linkplain #setReversed(boolean) reversed} scan.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Enable async prefetch for large table scans
     * AnyScan scan = AnyScan.create()
     *                      .setCaching(1000)
     *                      .setAsyncPrefetch(true);   // returns this scan
     * Boolean on = scan.isAsyncPrefetch();            // returns Boolean.TRUE
     *
     * // Optimal for processing-heavy scans where I/O can overlap computation
     * AnyScan optimizedScan = AnyScan.create()
     *                                .addFamily("data")
     *                                .setCaching(500)
     *                                .setAsyncPrefetch(true);
     * }</pre>
     *
     * @param asyncPrefetch {@code true} to enable async prefetching, {@code false} to disable
     * @return this AnyScan instance for method chaining
     * @see #isAsyncPrefetch()
     */
    public AnyScan setAsyncPrefetch(final boolean asyncPrefetch) {
        scan().setAsyncPrefetch(asyncPrefetch);

        return this;
    }

    /**
     * Returns the read type for this scan operation.
     * <p>
     * The read type controls how HBase reads data from disk, affecting performance
     * characteristics. Options include STREAM (for sequential reads) and PREAD
     * (for random reads).
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * ReadType def = scan.getReadType();   // returns ReadType.DEFAULT
     *
     * scan.setReadType(ReadType.STREAM);
     * ReadType rt = scan.getReadType();    // returns ReadType.STREAM
     * }</pre>
     *
     * @return the ReadType for this scan
     * @see #setReadType(ReadType)
     */
    public ReadType getReadType() {
        return scan().getReadType();
    }

    /**
     * Sets the read type for this scan operation.
     * <p>
     * The read type controls how HBase reads data from the underlying storage:</p>
     * <ul>
     *   <li>{@link ReadType#STREAM} - Optimized for sequential, large scans. Uses streaming reads.</li>
     *   <li>{@link ReadType#PREAD} - Optimized for random access patterns. Uses positioned reads.</li>
     *   <li>{@link ReadType#DEFAULT} - Let HBase choose the optimal read type based on scan characteristics.</li>
     * </ul>
     * <p>Note: HBase may override your choice in certain cases. For example, it will always use
     * pread for get scans regardless of this setting.</p>
     *
     * <p>{@code null} is rejected here rather than forwarded: the wrapped HBase {@link Scan} would
     * store it silently and only fail — with a bare {@code NullPointerException} raised deep inside
     * HBase's request encoder — when the scan is finally executed. Pass {@link ReadType#DEFAULT} to
     * let HBase choose.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // For large sequential table scans
     * AnyScan fullScan = AnyScan.create().setReadType(ReadType.STREAM);   // returns this scan
     * ReadType rt = fullScan.getReadType();                               // returns ReadType.STREAM
     *
     * // For small, targeted scans
     * AnyScan smallScan = AnyScan.create()
     *                           .withStartRow("key")
     *                           .setOneRowLimit()
     *                           .setReadType(ReadType.PREAD);
     *
     * // Edge: a null read type is rejected.
     * AnyScan.create().setReadType(null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param readType the type of read to perform (STREAM, PREAD, or DEFAULT); must not be {@code null}
     * @return this AnyScan instance for method chaining
     * @throws IllegalArgumentException if {@code readType} is {@code null}
     * @see #getReadType()
     * @see ReadType
     */
    public AnyScan setReadType(final ReadType readType) throws IllegalArgumentException {
        N.checkArgNotNull(readType, cs.readType);

        scan().setReadType(readType);

        return this;
    }

    /**
     * Returns whether server-progress cursor results are requested for this scan.
     * <p>
     * When enabled, HBase may return a special cursor-only {@code Result} when a server response
     * cannot otherwise yield a normal data result. It does not attach a cursor to every row.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean def = scan.isNeedCursorResult();   // returns false (disabled by default)
     *
     * scan.setNeedCursorResult(true);
     * boolean on = scan.isNeedCursorResult();    // returns true
     * }</pre>
     *
     * @return {@code true} if cursor results are needed, {@code false} otherwise
     * @see #setNeedCursorResult(boolean)
     * @see #createScanFromCursor(Cursor)
     */
    public boolean isNeedCursorResult() {
        return scan().isNeedCursorResult();
    }

    /**
     * Sets whether server-progress cursor results are needed for this scan.
     * <p>
     * When enabled, HBase may expose a special cursor-only {@code Result} for responses such as
     * heartbeats where the server made progress but cannot return a normal data result. The cursor
     * reports a row-level position; it is not an exact cell checkpoint and is not included with
     * every ordinary result.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().setNeedCursorResult(true);   // returns this scan
     * boolean on = scan.isNeedCursorResult();                      // returns true
     * // Check Result.isCursor() before calling Result.getCursor().
     * }</pre>
     *
     * @param needCursorResult {@code true} to enable cursor results, {@code false} to disable
     * @return this AnyScan instance for method chaining
     * @see #isNeedCursorResult()
     * @see #createScanFromCursor(Cursor)
     */
    public AnyScan setNeedCursorResult(final boolean needCursorResult) {
        scan().setNeedCursorResult(needCursorResult);

        return this;
    }

    /**
     * Returns a hash code value for this AnyScan.
     * <p>
     * The hash code is based on the underlying Scan object, ensuring consistency
     * with the equals method. Two AnyScan objects that are equal according to
     * {@link #equals(Object)} will have the same hash code.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * int hash = scan.hashCode();   // returns scan.val().hashCode()
     * }</pre>
     *
     * @return a hash code value for this object
     */
    @Override
    public int hashCode() {
        return scan().hashCode();
    }

    /**
     * Indicates whether some other object is "equal to" this AnyScan.
     * <p>
     * Equality is delegated to the underlying {@link Scan}, which does not override
     * {@link Object#equals(Object)} — so comparison is by reference identity, not by scan
     * configuration. Two distinct AnyScan instances are therefore equal only when they wrap the
     * very same {@link Scan} object; two separately built scans with identical settings are not
     * equal.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create();
     * boolean self = scan.equals(scan);            // returns true (same instance)
     * boolean nullCmp = scan.equals(null);         // returns false
     * boolean other = scan.equals("not a scan");   // returns false (not an AnyScan)
     *
     * // Edge: two independently built scans with identical settings are NOT equal.
     * boolean same = AnyScan.create().equals(AnyScan.create());   // returns false
     * }</pre>
     *
     * @param obj the reference object with which to compare
     * @return {@code true} if {@code obj} is an {@code AnyScan} wrapping the same {@link Scan} instance;
     *         {@code false} otherwise
     */
    @SuppressFBWarnings
    @Override
    public boolean equals(final Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj instanceof final AnyScan other) {
            return scan().equals(other.scan());
        }

        return false;
    }

    /**
     * Returns a string representation of this AnyScan.
     * <p>
     * The string representation includes detailed information about all scan
     * parameters such as row ranges, column families, qualifiers, filters,
     * time ranges, and other configuration settings. This is useful for
     * debugging and logging purposes.
     * </p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan scan = AnyScan.create().addFamily("cf");
     * String text = scan.toString();   // returns a non-null description of the scan
     * }</pre>
     *
     * @return a string representation of this AnyScan; never null
     * @throws NullPointerException if the wrapped scan has a {@code null} family map or a {@code null}
     *         {@code TimeRange} entry in {@code getColumnFamilyTimeRange()}
     */
    @Override
    public String toString() throws NullPointerException {
        return scan().toString();
    }
}
