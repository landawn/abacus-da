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

import static com.landawn.abacus.da.hbase.HBaseExecutor.toRowKeyBytes;

import java.io.IOException;
import java.util.List;

import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.util.Bytes;

import com.landawn.abacus.annotation.SuppressFBWarnings;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.util.N;

/**
 * Groups HBase mutations for one row in a {@link RowMutations} batch. The submission method determines
 * which mutation types the client can encode, as described below.
 *
 * <h2>Atomicity Guarantees</h2>
 * <p>When the wrapped {@link RowMutations} is submitted via an HBase API such as
 * {@code Table.mutateRow(RowMutations)}, the server applies the batch <strong>atomically</strong>.
 * All mutations take effect together or none do. Other clients cannot observe a partially applied
 * batch. HBase rejects additions with a row key different from this batch's key.</p>
 *
 * <p>This wrapper implements {@link Row} for row-key access and comparison. Pass the underlying
 * {@link RowMutations} from {@link #val()} to {@code Table.mutateRow(RowMutations)}.</p>
 *
 * <p>Any {@link Mutation} subtype accepted by {@link RowMutations} may be added here, but which
 * subtypes the client can encode depends on how the batch is submitted:</p>
 * <ul>
 *   <li>{@code Table.mutateRow(RowMutations)} and {@code checkAndMutate(...).thenMutate(RowMutations)}
 *       support {@link Put}, {@link Delete}, {@code Increment} and {@code Append}
 *       ({@code RequestConverter.buildMultiRequest} converts each of them, attaching a nonce for
 *       {@code Increment}/{@code Append}).</li>
 *   <li>Submitting a {@code RowMutations} as one element of {@code Table.batch(List<Row>)} also
 *       supports all four when RPC cell blocks are enabled (the default;
 *       {@code RequestConverter.buildNoDataRegionActions}). When cell blocks are disabled (no RPC
 *       codec configured), the batch is encoded by {@code RequestConverter.buildRegionAction}, which
 *       supports only {@link Put} and {@link Delete} and raises
 *       {@code DoNotRetryIOException("RowMutations supports only put and delete, ...")} for any other
 *       subtype while the request is built client-side.</li>
 * </ul>
 * <p>This wrapper therefore does not restrict the mutation type at {@code add(...)} time; use only
 * {@link Put} and {@link Delete} when the batch may be submitted through {@code Table.batch(...)}
 * on a connection with RPC cell blocks disabled.</p>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * AnyRowMutations mutations = AnyRowMutations.of("user123");
 * mutations.add(new Put(Bytes.toBytes("user123")).addColumn(family, qualifier, value));
 * mutations.add(new Delete(Bytes.toBytes("user123")).addColumn(family, qualifier));
 * }</pre>
 *
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API Documentation</a>
 * @see org.apache.hadoop.hbase.client.RowMutations
 * @see org.apache.hadoop.hbase.client.Put
 * @see org.apache.hadoop.hbase.client.Delete
 */
public final class AnyRowMutations implements Row {

    private final RowMutations rowMutations;

    /**
     * Package-private constructor: prefer {@link #of(Object)}. Creates a new
     * {@link RowMutations} for the given row key, which is converted to bytes via
     * {@link HBaseExecutor}.
     *
     * @param rowKey the row key shared by all mutations in this batch
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyRowMutations(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        rowMutations = new RowMutations(toRowKeyBytes(rowKey));
    }

    /**
     * Package-private constructor: prefer {@link #of(Object, int)}. Same as
     * {@link #AnyRowMutations(Object)} but pre-sizes the internal mutation list.
     *
     * @param rowKey the row key shared by all mutations in this batch
     * @param initialCapacity the initial capacity for the internal mutation list
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    AnyRowMutations(final Object rowKey, final int initialCapacity) throws IllegalArgumentException, RuntimeException {
        rowMutations = new RowMutations(toRowKeyBytes(rowKey), initialCapacity);
    }

    /**
     * Package-private constructor: prefer {@link #of(byte[])}. Creates a new
     * {@link RowMutations} for the given byte-array row key.
     *
     * @param rowKey the row key shared by all mutations in this batch, as a byte array
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, or its byte representation is empty or exceeds 32,767 bytes
     */
    AnyRowMutations(final byte[] rowKey) throws IllegalArgumentException {
        rowMutations = new RowMutations(rowKey);
    }

    /**
     * Package-private constructor: prefer {@link #of(byte[], int)}. Same as
     * {@link #AnyRowMutations(byte[])} but pre-sizes the internal mutation list.
     *
     * @param rowKey the row key shared by all mutations in this batch, as a byte array
     * @param initialCapacity the initial capacity for the internal mutation list
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, or its byte representation is empty or exceeds 32,767 bytes
     */
    AnyRowMutations(final byte[] rowKey, final int initialCapacity) throws IllegalArgumentException {
        rowMutations = new RowMutations(rowKey, initialCapacity);
    }

    /**
     * Package-private constructor: prefer {@link #of(RowMutations)}. Wraps (does not copy) an
     * existing {@link RowMutations} instance by reference.
     *
     * @param rm the existing {@link RowMutations} to wrap; must not be {@code null}
     * @throws IllegalArgumentException if {@code rm} is {@code null}
     */
    AnyRowMutations(final RowMutations rm) throws IllegalArgumentException {
        rowMutations = N.checkArgNotNull(rm, cs.rm);
    }

    /**
     * Factory: creates a new {@code AnyRowMutations} for the given row key. The row key is
     * converted to bytes via {@link HBaseExecutor}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyRowMutations mutations = AnyRowMutations.of("user123");
     * mutations.getRow();                  // returns Bytes.toBytes("user123")
     * mutations.val().getMutations();      // returns an empty list (no mutations yet)
     *
     * // A non-String key is stringified, then converted to UTF-8 bytes
     * AnyRowMutations numeric = AnyRowMutations.of(42);
     * numeric.getRow();                    // returns Bytes.toBytes("42")
     *
     * // Edge: a null row key is rejected by the underlying RowMutations
     * AnyRowMutations.of((Object) null);   // throws IllegalArgumentException
     *
     * // Edge: an empty value wrapper converts to no bytes and is rejected like null
     * AnyRowMutations.of(Optional.empty()); // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key shared by all mutations in this batch; must not be {@code null}
     * @return a new {@code AnyRowMutations} targeting {@code rowKey}
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (not a row-key value), or an empty value wrapper (such as an empty {@code Optional}, which
     *         converts to no bytes), or its byte representation is empty or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    public static AnyRowMutations of(final Object rowKey) throws IllegalArgumentException, RuntimeException {
        return new AnyRowMutations(rowKey);
    }

    /**
     * Factory: creates a new {@code AnyRowMutations} for the given row key with the supplied
     * initial capacity for the internal mutation list. Useful when the number of mutations is
     * known in advance to avoid list resizing.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyRowMutations mutations = AnyRowMutations.of("user123", 10);
     * mutations.getRow();                  // returns Bytes.toBytes("user123")
     * mutations.val().getMutations();      // returns an empty list (capacity is only a hint)
     *
     * // Edge: capacity is purely a sizing hint, so even a negative value is accepted
     * AnyRowMutations neg = AnyRowMutations.of("user123", -1);
     * neg.val().getMutations();            // returns an empty list
     *
     * // Edge: a null row key is rejected by the underlying RowMutations
     * AnyRowMutations.of((Object) null, 10); // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key shared by all mutations in this batch; must not be {@code null}
     * @param initialCapacity the initial capacity for the internal mutation list
     * @return a new {@code AnyRowMutations} targeting {@code rowKey}
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, an HBase operation or {@code Any*} wrapper, bare or held by a
     *         present value wrapper, collection or array (not a row-key value), or an empty value wrapper (which converts to no bytes), or its byte
     *         representation is empty or exceeds 32,767 bytes
     * @throws RuntimeException if converting {@code rowKey} to bytes invokes a failing string conversion
     */
    public static AnyRowMutations of(final Object rowKey, final int initialCapacity) throws IllegalArgumentException, RuntimeException {
        return new AnyRowMutations(rowKey, initialCapacity);
    }

    /**
     * Factory: creates a new {@code AnyRowMutations} for the given byte-array row key. Use this
     * overload when the row key is already in byte form to avoid conversion overhead.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] rowKey = Bytes.toBytes("user123");
     * AnyRowMutations mutations = AnyRowMutations.of(rowKey);
     * mutations.getRow();                  // returns a copy of rowKey (equal bytes, not rowKey itself)
     * mutations.val().getMutations();      // returns an empty list (no mutations yet)
     *
     * // Edge: a null byte[] row key is rejected by the underlying RowMutations
     * AnyRowMutations.of((byte[]) null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key shared by all mutations in this batch, as a byte array; must not be
     *               {@code null} or empty
     * @return a new {@code AnyRowMutations} targeting {@code rowKey}
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, or its byte representation is empty or exceeds 32,767 bytes
     */
    public static AnyRowMutations of(final byte[] rowKey) throws IllegalArgumentException {
        return new AnyRowMutations(rowKey);
    }

    /**
     * Factory: creates a new {@code AnyRowMutations} for the given byte-array row key with the
     * supplied initial capacity for the internal mutation list.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] rowKey = Bytes.toBytes("user123");
     * AnyRowMutations mutations = AnyRowMutations.of(rowKey, 5);
     * mutations.getRow();                  // returns a copy of rowKey (equal bytes, not rowKey itself)
     * mutations.val().getMutations();      // returns an empty list (capacity is only a hint)
     *
     * // Edge: capacity is purely a sizing hint, so even a negative value is accepted
     * AnyRowMutations neg = AnyRowMutations.of(rowKey, -1);
     * neg.val().getMutations();            // returns an empty list
     *
     * // Edge: a null byte[] row key is rejected by the underlying RowMutations
     * AnyRowMutations.of((byte[]) null, 5); // throws IllegalArgumentException
     * }</pre>
     *
     * @param rowKey the row key shared by all mutations in this batch, as a byte array; must not be
     *               {@code null} or empty
     * @param initialCapacity the initial capacity for the internal mutation list
     * @return a new {@code AnyRowMutations} targeting {@code rowKey}
     * @throws IllegalArgumentException if {@code rowKey} is {@code null}, or its byte representation is empty or exceeds 32,767 bytes
     */
    public static AnyRowMutations of(final byte[] rowKey, final int initialCapacity) throws IllegalArgumentException {
        return new AnyRowMutations(rowKey, initialCapacity);
    }

    /**
     * Factory: creates a new {@code AnyRowMutations} that holds the given mutations, for the row of the first one.
     * Mirrors {@link RowMutations#of(List)}. The list is copied, the mutations are not. A raw {@code List} also selects this
     * overload, so cast one that is a structured row key to {@code Object}. A list of {@code Any*} wrappers selects
     * {@link #of(Object)}, which rejects it: add the wrappers one by one, for example with {@link #add(AnyPut)}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] row = Bytes.toBytes("user123");
     * byte[] family = Bytes.toBytes("cf");
     * Put put = new Put(row).addColumn(family, Bytes.toBytes("name"), Bytes.toBytes("John"));
     * Delete delete = new Delete(row).addColumns(family, Bytes.toBytes("oldColumn"));
     *
     * AnyRowMutations mutations = AnyRowMutations.of(List.of(put, delete));
     * mutations.getRow();                  // returns Bytes.toBytes("user123")
     * mutations.getMutations().size();     // returns 2
     *
     * // Edge: an empty list names no row
     * AnyRowMutations.of(new ArrayList<Mutation>()); // throws IllegalArgumentException
     * }</pre>
     *
     * @param mutations the mutations to batch, all for the same row; must not be {@code null} or empty
     * @return a new {@code AnyRowMutations} containing {@code mutations} in list order
     * @throws IllegalArgumentException if {@code mutations} is {@code null}, empty or contains a {@code null} element
     * @throws IOException if the mutations do not all have the same row key
     * @see #add(List)
     */
    // Without this overload a list of mutations would bind to of(Object) and its text would become the row key.
    public static AnyRowMutations of(final List<? extends Mutation> mutations) throws IllegalArgumentException, IOException {
        N.checkArgNotEmpty(mutations, cs.mutations);

        final Mutation first = N.checkArgNotNull(mutations.get(0), cs.mutation);

        return new AnyRowMutations(first.getRow(), mutations.size()).add(mutations);
    }

    /**
     * Factory: wraps (does not copy) an existing HBase {@link RowMutations} instance.
     *
     * <p>The supplied {@link RowMutations} is retained by reference (consistent with
     * {@link AnyGet#of(org.apache.hadoop.hbase.client.Get)} and
     * {@link AnyScan#of(org.apache.hadoop.hbase.client.Scan)}): mutations added through the
     * returned {@code AnyRowMutations} or directly on {@code rm} are visible through both.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * RowMutations nativeRm = new RowMutations(Bytes.toBytes("user123"));
     * AnyRowMutations wrapped = AnyRowMutations.of(nativeRm);
     * assert wrapped.val() == nativeRm;    // true (wraps by reference)
     *
     * // Edge: a null RowMutations is rejected
     * AnyRowMutations.of((RowMutations) null); // throws IllegalArgumentException
     * }</pre>
     *
     * @param rm the existing HBase {@link RowMutations} to wrap; must not be {@code null}
     * @return a new {@code AnyRowMutations} wrapping {@code rm} by reference
     * @throws IllegalArgumentException if {@code rm} is {@code null}
     * @see #val()
     */
    public static AnyRowMutations of(final RowMutations rm) throws IllegalArgumentException {
        return new AnyRowMutations(rm);
    }

    /**
     * Returns the underlying HBase {@link RowMutations}. Pass it directly to HBase APIs (such as
     * {@code Table.mutateRow(RowMutations)}) that expect the native type.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyRowMutations mutations = AnyRowMutations.of("user123");
     * RowMutations rm = mutations.val();
     * rm.getRow();                         // returns Bytes.toBytes("user123")
     *
     * // The same live instance is returned on every call (no defensive copy)
     * assert mutations.val() == mutations.val();  // true
     *
     * // Pass the native type to an HBase API
     * // table.mutateRow(mutations.val()); // submits the batch atomically
     * }</pre>
     *
     * @return the wrapped {@link RowMutations}; never {@code null}
     */
    public RowMutations val() {
        return rowMutations;
    }

    /**
     * Appends a mutation to the batch. All mutations in the batch
     * must share the row key this {@code AnyRowMutations} was created with; HBase rejects a
     * mismatched row key with an {@link IOException}. When this batch is later submitted to the
     * server, the appended mutation participates in the row-level atomic apply described in the
     * {@linkplain AnyRowMutations class-level javadoc}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] family = Bytes.toBytes("cf");
     * byte[] qualifier = Bytes.toBytes("q");
     * byte[] value = Bytes.toBytes("v");
     * AnyRowMutations mutations = AnyRowMutations.of("user123");
     *
     * // Add a Put mutation; returns this for chaining
     * Put put = new Put(Bytes.toBytes("user123")).addColumn(family, qualifier, value);
     * mutations.add(put);                       // returns the same mutations instance
     * mutations.val().getMutations().size();    // returns 1
     *
     * // Add a Delete mutation
     * Delete delete = new Delete(Bytes.toBytes("user123")).addColumn(family, qualifier);
     * mutations.add(delete);                    // returns the same mutations instance
     * mutations.val().getMutations().size();    // returns 2
     *
     * // Edge: a mutation with a different row key is rejected
     * Put other = new Put(Bytes.toBytes("user999")).addColumn(family, qualifier, value);
     * mutations.add(other);                     // throws IOException
     * }</pre>
     *
     * @param mutation the mutation to add; {@link Put}, {@link Delete}, {@link org.apache.hadoop.hbase.client.Increment}
     *        and {@link org.apache.hadoop.hbase.client.Append} are all accepted by {@link RowMutations}
     * @return this AnyRowMutations instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code mutation} is null
     * @throws IOException if {@code mutation}'s row key does not match this batch's row key
     * @see Put
     * @see Delete
     * @see #add(List)
     */
    public AnyRowMutations add(final Mutation mutation) throws IllegalArgumentException, IOException {
        N.checkArgNotNull(mutation, cs.mutation);

        rowMutations.add(mutation);

        return this;
    }

    /**
     * Appends an {@link AnyPut} to this row-mutations batch.
     *
     * <p>Delegates to {@link #add(Mutation)} with {@code put.val()}. The put's row key must match
     * this batch's row key.</p>
     *
     * @param put the {@link AnyPut} to add; must not be {@code null}
     * @return this {@code AnyRowMutations} instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code put} is {@code null}
     * @throws IOException if {@code put}'s row key does not match this batch's row key
     * @see #add(Mutation)
     */
    public AnyRowMutations add(final AnyPut put) throws IllegalArgumentException, IOException {
        N.checkArgNotNull(put, cs.put);

        return add(put.val());
    }

    /**
     * Appends an {@link AnyDelete} to this row-mutations batch.
     *
     * <p>Delegates to {@link #add(Mutation)} with {@code delete.val()}. The delete's row key must
     * match this batch's row key.</p>
     *
     * @param delete the {@link AnyDelete} to add; must not be {@code null}
     * @return this {@code AnyRowMutations} instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code delete} is {@code null}
     * @throws IOException if {@code delete}'s row key does not match this batch's row key
     * @see #add(Mutation)
     */
    public AnyRowMutations add(final AnyDelete delete) throws IllegalArgumentException, IOException {
        N.checkArgNotNull(delete, cs.delete);

        return add(delete.val());
    }

    /**
     * Appends an {@link AnyAppend} to this row-mutations batch.
     *
     * <p>Delegates to {@link #add(Mutation)} with {@code append.val()}. The append's row key must
     * match this batch's row key.</p>
     *
     * @param append the {@link AnyAppend} to add; must not be {@code null}
     * @return this {@code AnyRowMutations} instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code append} is {@code null}
     * @throws IOException if {@code append}'s row key does not match this batch's row key
     * @see #add(Mutation)
     */
    public AnyRowMutations add(final AnyAppend append) throws IllegalArgumentException, IOException {
        N.checkArgNotNull(append, cs.append);

        return add(append.val());
    }

    /**
     * Appends an {@link AnyIncrement} to this row-mutations batch.
     *
     * <p>Delegates to {@link #add(Mutation)} with {@code increment.val()}. The increment's row key
     * must match this batch's row key.</p>
     *
     * @param increment the {@link AnyIncrement} to add; must not be {@code null}
     * @return this {@code AnyRowMutations} instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code increment} is {@code null}
     * @throws IOException if {@code increment}'s row key does not match this batch's row key
     * @see #add(Mutation)
     */
    public AnyRowMutations add(final AnyIncrement increment) throws IllegalArgumentException, IOException {
        N.checkArgNotNull(increment, cs.increment);

        return add(increment.val());
    }

    /**
     * Appends multiple mutations to the batch in a single call.
     * All mutations must share the row key this {@code AnyRowMutations} was created with. When
     * this batch is later submitted to the server, every appended mutation participates in the
     * row-level atomic apply described in the {@linkplain AnyRowMutations class-level javadoc}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * byte[] family = Bytes.toBytes("cf");
     * AnyRowMutations rowMutations = AnyRowMutations.of("user123");
     *
     * List<Mutation> mutations = new ArrayList<>();
     * mutations.add(new Put(Bytes.toBytes("user123"))
     *     .addColumn(family, Bytes.toBytes("name"), Bytes.toBytes("John")));
     * mutations.add(new Put(Bytes.toBytes("user123"))
     *     .addColumn(family, Bytes.toBytes("age"), Bytes.toBytes(30)));
     * mutations.add(new Delete(Bytes.toBytes("user123"))
     *     .addColumn(family, Bytes.toBytes("oldColumn")));
     *
     * rowMutations.add(mutations);                 // returns the same rowMutations instance
     * rowMutations.val().getMutations().size();    // returns 3
     *
     * // Edge: an empty list is a no-op; the batch is unchanged
     * AnyRowMutations empty = AnyRowMutations.of("user123");
     * empty.add(new ArrayList<Mutation>());        // returns the same empty instance
     * empty.val().getMutations().size();           // returns 0
     *
     * // Edge: a list containing a mismatched row key is rejected
     * AnyRowMutations m = AnyRowMutations.of("user123");
     * List<Mutation> bad = new ArrayList<>();
     * bad.add(new Put(Bytes.toBytes("user999")).addColumn(family, Bytes.toBytes("q"), Bytes.toBytes("v")));
     * m.add(bad);                                  // throws IOException
     * }</pre>
     *
     * @param mutations the list of mutations to add; {@link Put}, {@link Delete},
     *        {@link org.apache.hadoop.hbase.client.Increment} and {@link org.apache.hadoop.hbase.client.Append}
     *        are all accepted by {@link RowMutations}
     * @return this AnyRowMutations instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code mutations} is null or contains a null element
     * @throws IOException if any mutation's row key does not match this batch's row key; every row
     *         key is checked before anything is appended, so in that case none of {@code mutations}
     *         is added
     * @see Put
     * @see Delete
     * @see #add(Mutation)
     */
    public AnyRowMutations add(final List<? extends Mutation> mutations) throws IllegalArgumentException, IOException {
        N.checkArgNotNull(mutations, cs.mutations);

        for (final Mutation mutation : mutations) {
            N.checkArgNotNull(mutation, cs.mutation);
        }

        rowMutations.add(mutations);

        return this;
    }

    /**
     * Returns the row key shared by every mutation in this batch. Implementation of
     * {@link Row#getRow()}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyRowMutations mutations = AnyRowMutations.of("the-row-key");
     * mutations.getRow();                  // returns Bytes.toBytes("the-row-key")
     *
     * // The key is set once at construction and is independent of any added mutations
     * AnyRowMutations fromBytes = AnyRowMutations.of(Bytes.toBytes("row-1"));
     * fromBytes.getRow();                  // returns Bytes.toBytes("row-1")
     * }</pre>
     *
     * @return the row key as a byte array; never {@code null}
     */
    @Override
    public byte[] getRow() {
        return rowMutations.getRow();
    }

    /**
     * Returns an unmodifiable view of the mutations queued in this batch, in the order they were
     * added. Delegates to {@link RowMutations#getMutations()}.
     *
     * @return the list of mutations in this batch; never {@code null}
     * @see RowMutations#getMutations()
     */
    public List<Mutation> getMutations() {
        return rowMutations.getMutations();
    }

    /**
     * Returns the maximum priority across the queued mutations. An empty batch returns
     * {@link Integer#MIN_VALUE}. A nonempty batch containing only mutations with the default
     * priority returns {@link org.apache.hadoop.hbase.HConstants#PRIORITY_UNSET}.
     *
     * @return the result of {@link RowMutations#getMaxPriority()}, including its empty-batch sentinel
     * @see RowMutations#getMaxPriority()
     */
    public int getMaxPriority() {
        return rowMutations.getMaxPriority();
    }

    /**
     * Compares this batch with another {@link Row} by row key, using HBase's standard
     * lexicographic byte-array comparison. Implementation of {@link Row#compareTo(Row)}; the
     * underlying HBase method is itself deprecated in favour of {@link Row#COMPARATOR}.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyRowMutations a = AnyRowMutations.of("a");
     * AnyRowMutations b = AnyRowMutations.of("b");
     *
     * a.compareTo(b);                      // returns a negative int ("a" < "b")
     * b.compareTo(a);                      // returns a positive int ("b" > "a")
     *
     * // Edge: equal row keys compare as zero (mutation contents are not considered)
     * AnyRowMutations a2 = AnyRowMutations.of("a");
     * a.compareTo(a2);                     // returns 0
     * }</pre>
     *
     * @param other the {@link Row} to compare with
     * @return a negative integer, zero, or a positive integer as this row key is less than,
     *         equal to, or greater than {@code other}'s key
     * @throws NullPointerException if {@code other} is {@code null}
     * @deprecated As of HBase 2.0.0; will be removed in HBase 3.0.0. Use {@link Row#COMPARATOR}
     *             instead.
     */
    @Override
    @Deprecated
    public int compareTo(final Row other) throws NullPointerException {
        return rowMutations.compareTo(other);
    }

    /**
     * Returns a hash code value for this AnyRowMutations.
     *
     * <p>The hash code is identity-based on the underlying {@link RowMutations} instance and is
     * consistent with {@link #equals(Object)} (matching {@link AnyPut}, {@link AnyDelete},
     * {@link AnyAppend}, {@link AnyIncrement}, {@link AnyGet}, and {@link AnyScan}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyRowMutations mutations = AnyRowMutations.of("user123");
     * assert mutations.hashCode() == mutations.hashCode(); // true (stable; identity-based)
     * }</pre>
     *
     * @return a hash code value for this object
     * @see #equals(Object)
     */
    @Override
    public int hashCode() {
        return System.identityHashCode(rowMutations);
    }

    /**
     * Indicates whether some other object is "equal to" this AnyRowMutations.
     *
     * <p>Two {@code AnyRowMutations} instances are equal if and only if they wrap the same
     * underlying {@link RowMutations} instance (identity-based, matching {@link AnyPut},
     * {@link AnyDelete}, {@link AnyAppend}, {@link AnyIncrement}, {@link AnyGet}, and
     * {@link AnyScan}). Two separately constructed batches on the same row are not equal.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyRowMutations a = AnyRowMutations.of("user123");
     * AnyRowMutations b = AnyRowMutations.of("user123");
     *
     * a.equals(a);                                    // returns true (same instance)
     * a.equals(b);                                    // returns false (distinct underlying RowMutations)
     * a.equals(AnyRowMutations.of(a.val()));          // returns true (wraps the same RowMutations)
     *
     * // Edge: non-AnyRowMutations objects (including null) are never equal
     * a.equals("user123");                            // returns false
     * a.equals(null);                                 // returns false
     * }</pre>
     *
     * @param obj the reference object with which to compare
     * @return {@code true} if {@code obj} is an {@code AnyRowMutations} wrapping the same
     *         underlying {@link RowMutations} instance; {@code false} otherwise
     * @see #hashCode()
     */
    @SuppressFBWarnings
    @Override
    public boolean equals(final Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj instanceof final AnyRowMutations other) {
            return rowMutations == other.rowMutations;
        }

        return false;
    }

    /**
     * Returns an informative string representation of this {@code AnyRowMutations}, including
     * the binary-escaped row key and the queued mutations.
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyRowMutations mutations = AnyRowMutations.of("user123");
     * String text = mutations.toString();   // e.g. "AnyRowMutations{row=user123, mutations=[]}"
     * }</pre>
     *
     * @return a string representation of this {@code AnyRowMutations}; never {@code null}
     */
    @Override
    public String toString() {
        return "AnyRowMutations{row=" + Bytes.toStringBinary(rowMutations.getRow()) + ", mutations=" + rowMutations.getMutations() + "}";
    }
}
