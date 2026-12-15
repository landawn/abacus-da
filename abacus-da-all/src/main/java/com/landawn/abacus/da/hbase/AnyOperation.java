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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Map;

import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.Operation;

import com.landawn.abacus.exception.UncheckedIOException;
import com.landawn.abacus.util.N;

/**
 * Abstract base class that wraps an HBase {@link Operation} and exposes its
 * fingerprint / map / JSON / string representations through a simpler API that does not require
 * callers to convert between byte arrays and Java {@link String}s or {@link Object}s.
 *
 * <p>This class is the root of the {@code AnyOperation} hierarchy in the abacus-da library and
 * supplies the common metadata-introspection methods (fingerprint, {@code toMap}, {@code toJson},
 * {@code toString}) that every concrete operation wrapper inherits. Mutation-specific or
 * query-specific behaviour is added by the subclasses {@link AnyOperationWithAttributes},
 * {@link AnyMutation}, and {@link AnyQuery}.</p>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * AnyGet anyGet = AnyGet.of("user123");
 * Map<String, Object> fingerprint = anyGet.getFingerprint();
 * String json = anyGet.toJson();
 * }</pre>
 *
 * @param <AO> the concrete subtype of {@code AnyOperation}; declared so subclasses (such as
 *             {@link AnyOperationWithAttributes}) can return {@code AO} from fluent setters and
 *             preserve the concrete type during method chaining
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API Documentation</a>
 * @see org.apache.hadoop.hbase.client.Operation
 */
abstract class AnyOperation<AO extends AnyOperation<AO>> {

    /**
     * The underlying HBase {@link Operation} that every method on this class delegates to.
     * Exposed to subclasses (such as {@link AnyOperationWithAttributes}, {@link AnyMutation},
     * and {@link AnyQuery}) so that they may downcast to their corresponding HBase operation
     * type and invoke type-specific behaviour. Set once in the constructor and never reassigned.
     */
    protected final Operation op;

    /**
     * Constructs a new {@code AnyOperation} that delegates to the supplied HBase {@link Operation}.
     * The wrapped operation is stored in the {@code op} field and used by every other method on
     * this class.
     *
     * @param op the HBase {@link Operation} to wrap; must not be {@code null}
     * @throws IllegalArgumentException if {@code op} is {@code null}
     */
    protected AnyOperation(final Operation op) throws IllegalArgumentException {
        N.checkArgument(op != null, "Operation must not be null");
        this.op = op;
    }

    // Returns the rowLength bytes that start rowOffset bytes past the position of a bare ByteBuffer row key, or null when
    // rowKey is no ByteBuffer or the slice is invalid (rowLength not in [1, MAX_ROW_LENGTH], or the range not within the
    // remaining bytes). The buffer's position is not moved.
    // WHY: the sliced Append/Delete/Increment/Put row-key constructors converted a ByteBuffer row key with toRowKeyBytes,
    // which copies ALL remaining bytes, and the HBase sliced constructor then copied the slice out of that copy: an 8-byte
    // key in a 1 MB buffer allocated 1 MB per call. On null the caller converts with toRowKeyBytes and slices that copy, so
    // an invalid slice fails with the exception type, message and precedence of the HBase sliced constructor (Mutation.checkRow,
    // then Bytes.copy).
    static byte[] slicedByteBufferRowOrNull(final Object rowKey, final int rowOffset, final int rowLength) {
        if (!(rowKey instanceof final ByteBuffer buf) || rowLength <= 0 || rowLength > HConstants.MAX_ROW_LENGTH) {
            return null; // NOSONAR
        }

        final int remaining = buf.remaining();

        if (rowOffset < 0 || rowOffset > remaining - rowLength) {
            return null; // NOSONAR
        }

        final byte[] slice = new byte[rowLength];

        if (buf.hasArray()) {
            System.arraycopy(buf.array(), buf.arrayOffset() + buf.position() + rowOffset, slice, 0, rowLength);
        } else {
            final ByteBuffer dup = buf.duplicate();
            dup.position(dup.position() + rowOffset);
            dup.get(slice);
        }

        return slice;
    }

    /**
     * Returns the fingerprint of this operation as supplied by the underlying HBase
     * {@link Operation#getFingerprint()}. The fingerprint captures the structural shape of the
     * operation (such as the affected column families) but does not include row keys, qualifier
     * values, or other potentially high-cardinality identifiers; it is meant to group operations
     * with the same schema for metrics and monitoring rather than to uniquely identify them.
     *
     * @return the fingerprint map produced by the wrapped HBase operation; its keys and value
     *         shapes are defined by that concrete HBase operation
     * @throws NullPointerException if a wrapped mutation has a {@code null} family cell map (see
     *         {@code Mutation.setFamilyCellMap}), or a wrapped query has a {@code null} family map
     * @see #toMap()
     */
    public Map<String, Object> getFingerprint() throws NullPointerException {
        return op.getFingerprint();
    }

    /**
     * Converts this operation to a {@link Map} representation. Delegates to the underlying HBase
     * {@link Operation#toMap()}, which applies HBase's built-in total-column truncation budget (see
     * {@link #toMap(int)} to specify an explicit limit). The resulting map combines the
     * {@linkplain #getFingerprint() fingerprint} with row-, column-, and value-level details and
     * is intended for debugging, logging, or serialization.
     *
     * @return a {@code Map} representation of this operation; never {@code null}
     * @throws NullPointerException if a wrapped mutation has a {@code null} family cell map, a {@code null} cell list or a
     *         {@code null} cell within the column-description limit, or if a wrapped query has a {@code null} family map or a {@code null}
     *         {@code TimeRange} entry in {@code getColumnFamilyTimeRange()}
     * @throws IllegalArgumentException if the wrapped operation is a mutation whose stored TTL attribute is shorter
     *         than eight bytes
     * @see #toMap(int)
     * @see #getFingerprint()
     */
    public Map<String, Object> toMap() throws NullPointerException, IllegalArgumentException {
        return op.toMap();
    }

    /**
     * Converts this operation to a {@link Map} representation, passing {@code maxCols} as HBase's
     * total-column truncation budget. This is the explicit-limit counterpart to
     * {@link #toMap()} and is useful for very large operations where the full map would be
     * impractical to log or serialize.
     *
     * @param maxCols HBase's total-column truncation budget for the map representation
     * @return a {@code Map} representation generated with the requested truncation budget; never {@code null}
     * @throws NullPointerException if a wrapped mutation has a {@code null} family cell map, a {@code null} cell list or a
     *         {@code null} cell within the column-description limit, or if a wrapped query has a {@code null} family map or a {@code null}
     *         {@code TimeRange} entry in {@code getColumnFamilyTimeRange()}
     * @throws IllegalArgumentException if the wrapped operation is a mutation whose stored TTL attribute is shorter
     *         than eight bytes
     * @see #toMap()
     */
    public Map<String, Object> toMap(final int maxCols) throws NullPointerException, IllegalArgumentException {
        return op.toMap(maxCols);
    }

    /**
     * Serializes this operation to a JSON string by delegating to
     * {@link Operation#toJSON()}. The representation is intended for diagnostics and is subject
     * to HBase's default total-column truncation budget; it is not HBase's wire format. Use
     * {@link #toJson(int)} when an explicit limit is required. The underlying
     * {@link IOException} thrown by HBase is wrapped as an {@link UncheckedIOException}.
     *
     * @return a JSON string representation of this operation; never {@code null}
     * @throws NullPointerException if a wrapped mutation has a {@code null} family cell map, a {@code null} cell list or a
     *         {@code null} cell within the column-description limit, or if a wrapped query has a {@code null} family map or a {@code null}
     *         {@code TimeRange} entry in {@code getColumnFamilyTimeRange()}
     * @throws IllegalArgumentException if the wrapped operation is a mutation whose stored TTL attribute is shorter
     *         than eight bytes
     * @throws UncheckedIOException if HBase's JSON serialization throws an {@link IOException}
     * @see #toJson(int)
     */
    public String toJson() throws NullPointerException, IllegalArgumentException, UncheckedIOException {
        try {
            return op.toJSON();
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Serializes this operation to a JSON string using {@code maxCols} as HBase's total-column
     * truncation budget. The explicit-limit counterpart to {@link #toJson()}; useful for
     * very large operations where the full JSON would be impractical to log.
     *
     * @param maxCols HBase's total-column truncation budget for the JSON representation
     * @return a JSON string representation generated with the requested truncation budget; never {@code null}
     * @throws NullPointerException if a wrapped mutation has a {@code null} family cell map, a {@code null} cell list or a
     *         {@code null} cell within the column-description limit, or if a wrapped query has a {@code null} family map or a {@code null}
     *         {@code TimeRange} entry in {@code getColumnFamilyTimeRange()}
     * @throws IllegalArgumentException if the wrapped operation is a mutation whose stored TTL attribute is shorter
     *         than eight bytes
     * @throws UncheckedIOException if HBase's JSON serialization throws an {@link IOException}
     * @see #toJson()
     */
    public String toJson(final int maxCols) throws NullPointerException, IllegalArgumentException, UncheckedIOException {
        try {
            return op.toJSON(maxCols);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Returns a human-readable string representation of this operation. The exact format is
     * delegated to the underlying HBase {@link Operation#toString()} implementation.
     *
     * @return a string representation of this operation; never {@code null}
     * @throws NullPointerException if a wrapped mutation has a {@code null} family cell map, a {@code null} cell list or a
     *         {@code null} cell within the column-description limit, or if a wrapped query has a {@code null} family map or a {@code null}
     *         {@code TimeRange} entry in {@code getColumnFamilyTimeRange()}
     * @throws IllegalArgumentException if the wrapped operation is a mutation whose stored TTL attribute is shorter
     *         than eight bytes
     * @see #toString(int)
     */
    @Override
    public String toString() throws NullPointerException, IllegalArgumentException {
        return op.toString();
    }

    /**
     * Returns a human-readable string representation of this operation using {@code maxCols} as
     * HBase's total-column truncation budget. Useful for limiting log output for very large operations.
     *
     * @param maxCols HBase's total-column truncation budget for the string representation
     * @return a string representation generated with the requested truncation budget; never {@code null}
     * @throws NullPointerException if a wrapped mutation has a {@code null} family cell map, a {@code null} cell list or a
     *         {@code null} cell within the column-description limit, or if a wrapped query has a {@code null} family map or a {@code null}
     *         {@code TimeRange} entry in {@code getColumnFamilyTimeRange()}
     * @throws IllegalArgumentException if the wrapped operation is a mutation whose stored TTL attribute is shorter
     *         than eight bytes
     * @see #toString()
     */
    public String toString(final int maxCols) throws NullPointerException, IllegalArgumentException {
        return op.toString(maxCols);
    }
}
