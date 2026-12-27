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

import java.util.Map;

import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.IsolationLevel;
import org.apache.hadoop.hbase.client.Query;
import org.apache.hadoop.hbase.client.QueryMetrics;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.exceptions.DeserializationException;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.filter.IncompatibleFilterException;
import org.apache.hadoop.hbase.io.TimeRange;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.Authorizations;

import com.landawn.abacus.da.cs;
import com.landawn.abacus.util.N;

/**
 * Abstract base wrapper for HBase {@link Query} operations — the read-side counterpart of
 * {@link AnyMutation}. Concrete subclasses are {@link AnyGet} and {@link AnyScan}.
 *
 * <p>This class exposes the read-time controls that are common to both single-row Gets and
 * multi-row Scans: server-side {@link Filter}s, {@link Consistency} level, {@link Authorizations},
 * row-level ACLs, replica targeting, {@link IsolationLevel}, the load-column-families-on-demand
 * hint, per-result query metrics, and per-family time ranges. String family / qualifier names are converted to byte arrays
 * via {@link HBaseExecutor}.</p>
 *
 * <h2>Key features</h2>
 * <ul>
 * <li><strong>Server-side filtering</strong>: any {@link Filter} or {@code FilterList}.</li>
 * <li><strong>Consistency control</strong>: strong reads from the primary, or timeline-consistent
 *     reads from any replica.</li>
 * <li><strong>Security</strong>: visibility-label {@link Authorizations} and ACL bytes.</li>
 * <li><strong>Performance tuning</strong>: on-demand column-family loading, explicit replica id,
 *     {@link IsolationLevel}, and per-family time ranges.</li>
 * </ul>
 *
 * <h2>Common usage patterns</h2>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * AnyGet anyQuery = AnyGet.of("user123");
 *
 * // Basic query with filtering
 * anyQuery.setFilter(new SingleColumnValueFilter(family, qualifier, CompareOperator.EQUAL, value))
 *         .setConsistency(Consistency.STRONG)
 *         .setAuthorizations(new Authorizations("PUBLIC", "INTERNAL"));
 *
 * // Performance-optimized query
 * anyQuery.setLoadColumnFamiliesOnDemand(true)
 *         .setConsistency(Consistency.TIMELINE)   // a Get honours the replica id only for a TIMELINE read (a STRONG get
 *                                                 // reads the primary); a Scan reads a pinned replica under either consistency
 *         .setReplicaId(1)  // Read from a specific replica
 *         .setIsolationLevel(IsolationLevel.READ_COMMITTED);
 *
 * // Time-range filtering per column family
 * long startTime = System.currentTimeMillis() - TimeUnit.HOURS.toMillis(1);
 * anyQuery.setColumnFamilyTimeRange("metrics", startTime, System.currentTimeMillis());
 * }</pre>
 *
 * <h2>Consistency levels (see {@link Consistency})</h2>
 * <ul>
 * <li><strong>STRONG</strong>: read from the primary region replica only.</li>
 * <li><strong>TIMELINE</strong>: read from any replica; results may be slightly stale.</li>
 * </ul>
 *
 * <h2>Isolation levels (see {@link IsolationLevel})</h2>
 * <ul>
 * <li><strong>READ_COMMITTED</strong>: only committed data is visible (default).</li>
 * <li><strong>READ_UNCOMMITTED</strong>: in-flight writes are also visible.</li>
 * </ul>
 *
 * @param <AQ> the concrete subtype of {@code AnyQuery}; declared so fluent setters can return
 *             {@code AQ} and preserve the concrete type during chaining
 * @see AnyOperationWithAttributes
 * @see Query
 * @see AnyGet
 * @see AnyScan
 * @see Filter
 * @see Consistency
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API Documentation</a>
 */
abstract class AnyQuery<AQ extends AnyQuery<AQ>> extends AnyOperationWithAttributes<AQ> {

    /**
     * Constructs a new {@code AnyQuery} that delegates to the supplied HBase {@link Query}. The
     * wrapped query is stored in the superclass {@link AnyOperation#op} field.
     *
     * @param query the HBase {@link Query} to wrap; must not be {@code null}
     * @throws IllegalArgumentException if {@code query} is {@code null}
     */
    protected AnyQuery(final Query query) throws IllegalArgumentException {
        super(query);
    }

    private Query query() {
        return (Query) op;
    }

    /**
     * Returns the server-side {@link Filter} currently attached to this query, or {@code null} if
     * none has been set.
     *
     * @return the current {@link Filter}, or {@code null} if no filter is set
     * @see #setFilter(Filter)
     * @see Filter
     */
    public Filter getFilter() {
        return query().getFilter();
    }

    /**
     * Attaches a server-side {@link Filter} to this query, replacing any previous filter. Per HBase,
     * only the filter's {@code filterCell} step runs after HBase's standard TTL / column-matching /
     * delete-marker / max-versions checks.
     *
     * <p><strong>Common filter types:</strong></p>
     * <ul>
     * <li><strong>SingleColumnValueFilter</strong>: filter rows based on a column value</li>
     * <li><strong>PrefixFilter</strong>: match rows by row-key prefix</li>
     * <li><strong>ColumnPrefixFilter</strong>: match columns by qualifier prefix</li>
     * <li><strong>FilterList</strong>: combine filters with AND/OR logic</li>
     * <li><strong>PageFilter</strong>: cap the number of rows returned</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan query = AnyScan.create();
     *
     * // Match an age written by AnyPut.addColumn("profile", "age", 30) as decimal text.
     * Filter filter = new SingleColumnValueFilter(
     *     Bytes.toBytes("profile"), Bytes.toBytes("age"), CompareOperator.EQUAL, Bytes.toBytes("30")
     * );
     *
     * FilterList filterList = new FilterList(FilterList.Operator.MUST_PASS_ALL);
     * filterList.addFilter(filter);
     * filterList.addFilter(new PrefixFilter(Bytes.toBytes("user:")));
     * filterList.addFilter(new PageFilter(100));
     * query.setFilter(filterList);
     * }</pre>
     *
     * @param filter the {@link Filter} to apply; pass {@code null} to clear any existing filter
     * @return this query instance, to allow fluent method chaining
     * @throws IncompatibleFilterException if this query is an {@link AnyScan} with a positive batch
     *         ({@link AnyScan#setBatch(int)}) and {@code filter}'s {@link Filter#hasFilterRow()} returns {@code true};
     *         the previous filter is then kept
     * @see #getFilter()
     * @see Filter
     */
    public AQ setFilter(final Filter filter) throws IncompatibleFilterException {
        query().setFilter(filter);

        return self();
    }

    /**
     * Returns the visibility {@link Authorizations} attached to this query. Cells whose
     * visibility expression is not satisfied by this set are filtered out by the server.
     *
     * <p>Unlike {@link #toJson()} — which wraps HBase's {@link java.io.IOException} as an
     * {@link com.landawn.abacus.exception.UncheckedIOException} because a JSON serialization failure is non-recoverable —
     * this method intentionally surfaces the checked {@link DeserializationException}. The exception
     * signals a corrupt or undecodable stored authorizations expression, a condition the caller may
     * legitimately want to detect and handle, so it is propagated rather than hidden.</p>
     *
     * @return the {@link Authorizations} previously set, or {@code null} if none has been set
     * @throws DeserializationException if the stored authorizations cannot be deserialized by HBase
     * @see #setAuthorizations(Authorizations)
     * @see Authorizations
     */
    public Authorizations getAuthorizations() throws DeserializationException {
        return query().getAuthorizations();
    }

    /**
     * Sets the visibility labels this query is allowed to read. Cells whose visibility
     * expression is not satisfied by these labels are filtered out by the server.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyGet query = AnyGet.of("user123");
     *
     * // User has PUBLIC and INTERNAL clearance
     * Authorizations auths = new Authorizations("PUBLIC", "INTERNAL");
     * query.setAuthorizations(auths);
     *
     * // Edge: a null value is rejected.
     * query.setAuthorizations(null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param authorizations the {@link Authorizations} to apply; must not be {@code null}
     * @return this query instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code authorizations} is {@code null}
     * @throws NullPointerException if {@code authorizations} holds a {@code null} label list or a
     *         {@code null} label (raised by HBase while serializing the labels)
     * @see #getAuthorizations()
     * @see Authorizations
     */
    public AQ setAuthorizations(final Authorizations authorizations) throws IllegalArgumentException, NullPointerException {
        N.checkArgNotNull(authorizations, cs.authorizations);

        query().setAuthorizations(authorizations);

        return self();
    }

    /**
     * Returns the serialized Access Control List attached to this query. The bytes are the
     * protobuf-serialized form of the user-to-permission map written by
     * {@link #setACL(String, Permission)} or {@link #setACL(Map)}.
     *
     * @return the serialized ACL bytes, or {@code null} if no ACL has been set
     * @see #setACL(String, Permission)
     * @see #setACL(Map)
     * @see Permission
     */
    public byte[] getACL() {
        return query().getACL();
    }

    /**
     * Grants the specified {@link Permission} to a single user on this query. Existing ACL
     * settings on the query are replaced.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyGet query = AnyGet.of("user123");
     *
     * // Grant read permission to a specific user
     * query.setACL("alice", new Permission(Permission.Action.READ));
     *
     * // Edge: neither argument may be null.
     * query.setACL(null, new Permission(Permission.Action.READ));   // throws IllegalArgumentException
     * query.setACL("alice", (Permission) null);                     // throws IllegalArgumentException
     * }</pre>
     *
     * @param user the username to grant permissions to; must not be {@code null}
     * @param perms the {@link Permission} defining the allowed actions; must not be {@code null}
     * @return this query instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code user} or {@code perms} is {@code null}
     * @see #getACL()
     * @see #setACL(Map)
     * @see Permission
     */
    public AQ setACL(final String user, final Permission perms) throws IllegalArgumentException {
        N.checkArgNotNull(user, cs.user);
        N.checkArgNotNull(perms, cs.perms);

        query().setACL(user, perms);

        return self();
    }

    /**
     * Grants the specified {@link Permission}s to multiple users on this query. Existing ACL
     * settings on the query are replaced.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyGet query = AnyGet.of("user123");
     * Map<String, Permission> acl = new HashMap<>();
     * acl.put("alice", new Permission(Permission.Action.READ));
     * acl.put("bob", new Permission(Permission.Action.READ));
     * query.setACL(acl);
     *
     * // Edge: a null map is rejected.
     * query.setACL((Map<String, Permission>) null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param perms a map of username to {@link Permission}; must not be {@code null} and must not
     *              contain {@code null} keys or values
     * @return this query instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code perms} is {@code null}
     * @throws NullPointerException if a username key or a permission value in {@code perms} is
     *         {@code null} (raised by the wrapped {@link Query#setACL(Map)} while serializing the ACL)
     * @see #getACL()
     * @see #setACL(String, Permission)
     * @see Permission
     */
    public AQ setACL(final Map<String, Permission> perms) throws IllegalArgumentException, NullPointerException {
        N.checkArgNotNull(perms, cs.perms);

        query().setACL(perms);

        return self();
    }

    /**
     * Returns the {@link Consistency} level configured for this query.
     * <ul>
     * <li><strong>STRONG</strong>: always read from the primary region replica.</li>
     * <li><strong>TIMELINE</strong>: may read from any replica; the result can be stale.</li>
     * </ul>
     *
     * @return the current consistency level
     * @see #setConsistency(Consistency)
     * @see Consistency
     */
    public Consistency getConsistency() {
        return query().getConsistency();
    }

    /**
     * Sets the {@link Consistency} level for this query.
     * <ul>
     * <li><strong>STRONG</strong>: reads from the primary replica only — slower but always consistent.</li>
     * <li><strong>TIMELINE</strong>: reads from any available replica — faster but potentially stale.</li>
     * </ul>
     *
     * <p>Combine with {@link #setReplicaId(int)} to pin a TIMELINE read to a specific replica.</p>
     *
     * @param consistency the consistency level to apply; must not be {@code null}
     * @return this query instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code consistency} is {@code null}
     * @see #getConsistency()
     * @see #setReplicaId(int)
     * @see Consistency
     */
    public AQ setConsistency(final Consistency consistency) throws IllegalArgumentException {
        N.checkArgNotNull(consistency, cs.consistency);

        query().setConsistency(consistency);

        return self();
    }

    /**
     * Returns the region replica id this query is pinned to, or {@code -1} when none has been
     * pinned (in which case the read is satisfied by the primary, or by any replica when
     * {@link Consistency#TIMELINE} is in effect).
     *
     * @return the pinned replica id, or {@code -1} if none
     * @see #setReplicaId(int)
     * @see #setConsistency(Consistency)
     */
    public int getReplicaId() {
        return query().getReplicaId();
    }

    /**
     * Pins this query to a specific region replica id. Intended for advanced use cases such as
     * spreading read load across replicas or reading from a geographically closer replica;
     * normally combined with {@link #setConsistency(Consistency)} of {@link Consistency#TIMELINE}.
     *
     * <p>A scan reads the pinned replica under either consistency. A single get does so only with
     * {@code TIMELINE}; a {@code STRONG} get reads the primary. A batch of two or more gets ignores the
     * pinned replica: it reads the primary first and, with {@code TIMELINE}, may then try all other replicas.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyGet query = AnyGet.of("user123");
     * query.setConsistency(Consistency.TIMELINE)
     *      .setReplicaId(1);   // Read from replica 1 instead of primary (0)
     * }</pre>
     *
     * @param id the replica id to read from ({@code -1} = unpinned / default; {@code 0} = primary; {@code 1+} = secondaries)
     * @return this query instance, to allow fluent method chaining
     * @see #getReplicaId()
     * @see #setConsistency(Consistency)
     * @see Consistency#TIMELINE
     */
    public AQ setReplicaId(final int id) {
        query().setReplicaId(id);

        return self();
    }

    /**
     * Returns the {@link IsolationLevel} configured for this query.
     * <ul>
     * <li><strong>READ_COMMITTED</strong>: only committed data is visible (default).</li>
     * <li><strong>READ_UNCOMMITTED</strong>: also includes in-flight writes that have not yet
     *     been committed.</li>
     * </ul>
     *
     * @return the isolation level; defaults to {@link IsolationLevel#READ_COMMITTED} when none
     *         has been set explicitly
     * @throws ArrayIndexOutOfBoundsException if the stored isolation-level attribute is empty or contains an invalid ordinal
     * @see #setIsolationLevel(IsolationLevel)
     * @see IsolationLevel
     */
    public IsolationLevel getIsolationLevel() throws ArrayIndexOutOfBoundsException {
        return query().getIsolationLevel();
    }

    /**
     * Sets the {@link IsolationLevel} for this query, controlling whether in-flight (uncommitted)
     * writes are visible.
     * <ul>
     * <li><strong>READ_COMMITTED</strong>: only committed data is visible — stronger guarantee.</li>
     * <li><strong>READ_UNCOMMITTED</strong>: also includes in-progress modifications and may expose
     *     a state that a committed read would not yet observe.</li>
     * </ul>
     *
     * @param level the isolation level to apply; must not be {@code null}
     * @return this query instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code level} is {@code null}
     * @see #getIsolationLevel()
     * @see IsolationLevel
     */
    public AQ setIsolationLevel(final IsolationLevel level) throws IllegalArgumentException {
        N.checkArgNotNull(level, cs.level);

        query().setIsolationLevel(level);

        return self();
    }

    /**
     * Returns whether the server is asked to report {@link QueryMetrics} with the results of this query.
     *
     * @return {@code true} if query metrics are requested, {@code false} (the default) otherwise
     * @see #setQueryMetricsEnabled(boolean)
     */
    public boolean isQueryMetricsEnabled() {
        return query().isQueryMetricsEnabled();
    }

    /**
     * Sets whether the server reports {@link QueryMetrics}, such as the number of block bytes scanned, with each
     * {@link Result} of this query. An existence check returns no {@code Result} and therefore no metrics. Neither has a
     * scanned row that the client assembled from several partial results.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyGet query = AnyGet.of("user123").setQueryMetricsEnabled(true);
     * QueryMetrics metrics = hbaseExecutor.get("users", query).getMetrics();   // null if the server reported none
     * }</pre>
     *
     * @param enabled {@code true} to request query metrics, {@code false} to leave them out
     * @return this query instance, to allow fluent method chaining
     * @see #isQueryMetricsEnabled()
     * @see Result#getMetrics()
     */
    public AQ setQueryMetricsEnabled(final boolean enabled) {
        query().setQueryMetricsEnabled(enabled);

        return self();
    }

    /**
     * Returns the raw {@code loadColumnFamiliesOnDemand} setting as it was supplied to
     * {@code setLoadColumnFamiliesOnDemand(boolean)}, or {@code null} when it has not been configured.
     * An unset value is not sent with the request, so the region server applies its own configured default.
     *
     * @return the raw setting, or {@code null} if it has not been set
     * @see #setLoadColumnFamiliesOnDemand(boolean)
     * @see #doLoadColumnFamiliesOnDemand()
     */
    public Boolean getLoadColumnFamiliesOnDemandValue() {
        return query().getLoadColumnFamiliesOnDemandValue();
    }

    /**
     * Sets whether column families should be loaded on-demand to optimize performance for filtered queries.
     * <p>
     * When enabled, HBase only loads column family data for rows that pass the filter criteria,
     * rather than loading all column families for all rows. This can provide significant performance
     * improvements when using column-specific filters (like SingleColumnValueFilter) on tables with
     * large column families.
     * </p>
     *
     * <p><strong>Performance Benefits:</strong></p>
     * <ul>
     * <li>Dramatically reduces I/O when filtering on specific columns</li>
     * <li>Reduces network traffic by not loading unnecessary column family data</li>
     * <li>Most beneficial with {@code SingleColumnValueFilter} and {@code filterIfMissing=true}</li>
     * </ul>
     *
     * <p><strong>Important Consistency Considerations:</strong></p>
     * <p>Enabling on-demand loading can lead to inconsistent results in concurrent environments:</p>
     * <ol>
     * <li><strong>Phantom Rows</strong>: Concurrent updates to multiple column families may result
     *     in rows with mixed old/new data that never actually existed as a consistent snapshot.
     *     Example: Filtering on "cat_videos == 1" during a concurrent update changing both
     *     cat_videos and video columns might return {cat_videos=1, video="new_value"}.</li>
     * <li><strong>Missing Column Families</strong>: Concurrent region splits on tables with 3+
     *     column families may result in some rows missing certain column families.</li>
     * </ol>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyScan query = AnyScan.create();
     *
     * // Enable on-demand loading for performance
     * query.setLoadColumnFamiliesOnDemand(true)
     *      .setFilter(new SingleColumnValueFilter(
     *          family, Bytes.toBytes("status"),
     *          CompareOperator.EQUAL,
     *          Bytes.toBytes("active")
     *      ));
     * }</pre>
     *
     * @param value {@code true} to enable on-demand column family loading;
     *              {@code false} to load all column families upfront. If this method is never called,
     *              the region server's configured default applies
     * @return this query instance, to allow fluent method chaining
     * @see #doLoadColumnFamiliesOnDemand()
     * @see #getLoadColumnFamiliesOnDemandValue()
     */
    public AQ setLoadColumnFamiliesOnDemand(final boolean value) {
        query().setLoadColumnFamiliesOnDemand(value);

        return self();
    }

    /**
     * Returns whether on-demand column family loading was explicitly enabled on this query. An unset
     * value also yields {@code false}, although the region server then applies its own configured default;
     * use {@link #getLoadColumnFamiliesOnDemandValue()} to tell the two apart.
     *
     * @return {@code true} if on-demand column family loading was enabled on this query, {@code false} otherwise
     * @see #setLoadColumnFamiliesOnDemand(boolean)
     * @see #getLoadColumnFamiliesOnDemandValue()
     */
    public boolean doLoadColumnFamiliesOnDemand() {
        return query().doLoadColumnFamiliesOnDemand();
    }

    /**
     * Returns the per-column-family time ranges set on this query. Keys are family names as
     * byte arrays; values are the {@link TimeRange} restrictions applied to those families.
     * The returned map is the live map held by the wrapped {@link Query} (not a copy), so
     * mutating it changes this query; use the {@code setColumnFamilyTimeRange} overloads for updates.
     *
     * @return the per-family time-range map; never {@code null} but may be empty
     * @see #setColumnFamilyTimeRange(String, long, long)
     * @see TimeRange
     */
    public Map<byte[], TimeRange> getColumnFamilyTimeRange() {
        return query().getColumnFamilyTimeRange();
    }

    /**
     * Sets a time range filter for a specific column family to retrieve only versions within the specified period.
     * <p>
     * This method restricts the query to only return cell versions with timestamps in the range
     * [minStamp, maxStamp) for the specified column family. This is useful when different column
     * families have different update patterns or when you need temporal filtering on specific
     * column families without affecting others.
     * </p>
     *
     * <p><strong>Important Notes:</strong></p>
     * <ul>
     * <li>The time range is half-open: includes minStamp (inclusive) but excludes maxStamp (exclusive)</li>
     * <li>Column family time ranges take precedence over any global time range</li>
     * <li>Default behaviour returns only the latest version (max-versions = 1)</li>
     * <li>To retrieve multiple versions within the time range, also widen the max-versions setting
     *     on the concrete query (e.g. {@code AnyGet.readVersions(int)} / {@code AnyScan.readVersions(int)})</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyGet query = AnyGet.of("user123");
     *
     * // Get data from the last hour for "metrics" column family
     * long endTime = System.currentTimeMillis();
     * long startTime = endTime - TimeUnit.HOURS.toMillis(1);
     * query.setColumnFamilyTimeRange("metrics", startTime, endTime);
     *
     * // Get last 5 versions from the last 24 hours
     * AnyGet get = AnyGet.of(rowKey);
     * get.readVersions(5)
     *    .setColumnFamilyTimeRange("data",
     *        System.currentTimeMillis() - TimeUnit.DAYS.toMillis(1),
     *        System.currentTimeMillis());
     * }</pre>
     *
     * @param cf the column family name, encoded as UTF-8
     * @param minStamp minimum timestamp, in milliseconds, inclusive
     * @param maxStamp maximum timestamp, in milliseconds, exclusive
     * @return this query instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code cf} is null, empty or longer than 127 bytes,
     *         a timestamp is negative or the upper bound precedes the lower bound
     * @see #setColumnFamilyTimeRange(byte[], long, long)
     * @see #getColumnFamilyTimeRange()
     * @see TimeRange
     */
    public AQ setColumnFamilyTimeRange(final String cf, final long minStamp, final long maxStamp) throws IllegalArgumentException {
        return setColumnFamilyTimeRange(toFamilyQualifierBytes(cf), minStamp, maxStamp);
    }

    /**
     * Sets a time range filter for a specific column family using a byte array column family name.
     * <p>
     * This is the byte array variant of {@link #setColumnFamilyTimeRange(String, long, long)}.
     * Use this method when you already have the column family name as a byte array to avoid
     * additional conversion overhead.
     * </p>
     *
     * <p><strong>Important Notes:</strong></p>
     * <ul>
     * <li>The time range is half-open: includes minStamp (inclusive) but excludes maxStamp (exclusive)</li>
     * <li>Column family time ranges take precedence over any global time range</li>
     * <li>Default behaviour returns only the latest version (max-versions = 1)</li>
     * <li>To retrieve multiple versions within the time range, also widen the max-versions setting
     *     on the concrete query (e.g. {@code AnyGet.readVersions(int)} / {@code AnyScan.readVersions(int)})</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyGet query = AnyGet.of("user123");
     * byte[] cfBytes = Bytes.toBytes("metrics");
     * long endTime = System.currentTimeMillis();
     * long startTime = endTime - TimeUnit.HOURS.toMillis(1);
     * query.setColumnFamilyTimeRange(cfBytes, startTime, endTime);
     * }</pre>
     *
     * @param cf the column family name in bytes
     * @param minStamp minimum timestamp, in milliseconds, inclusive
     * @param maxStamp maximum timestamp, in milliseconds, exclusive
     * @return this query instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code cf} is null, empty or longer than 127 bytes,
     *         a timestamp is negative or the upper bound precedes the lower bound
     * @see #setColumnFamilyTimeRange(String, long, long)
     * @see #getColumnFamilyTimeRange()
     * @see TimeRange
     */
    public AQ setColumnFamilyTimeRange(final byte[] cf, final long minStamp, final long maxStamp) throws IllegalArgumentException {
        query().setColumnFamilyTimeRange(checkFamily(cf), minStamp, maxStamp);

        return self();
    }
}
