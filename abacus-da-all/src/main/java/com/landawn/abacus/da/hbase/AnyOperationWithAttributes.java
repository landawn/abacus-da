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

import java.util.Map;

import org.apache.hadoop.hbase.client.OperationWithAttributes;

import com.landawn.abacus.da.cs;
import com.landawn.abacus.util.N;

/**
 * Abstract wrapper around HBase {@link OperationWithAttributes} that exposes attribute, operation
 * identifier, and priority management through a fluent API with automatic value conversion.
 *
 * <p>This class extends {@link AnyOperation} and is the common base for the two main families of
 * HBase operations that carry attributes: {@link AnyQuery} (and its concrete subclasses
 * {@link AnyGet}, {@link AnyScan}) and {@link AnyMutation} (and its concrete subclasses
 * {@link AnyPut}, {@link AnyDelete}, {@link AnyAppend}, {@link AnyIncrement}). Attribute
 * values supplied to {@link #setAttribute(String, Object)} are converted to byte arrays via
 * {@link HBaseExecutor#toRawBytes(Object)} before being stored on the underlying HBase
 * operation. That conversion preserves {@code byte[]} values and the remaining bytes of a
 * {@link java.nio.ByteBuffer}; strings use HBase's UTF-8 encoding and other objects use their
 * Abacus string representation. It is not a general-purpose object serialization format.</p>
 *
 * <p>Key features:</p>
 * <ul>
 * <li><strong>Attribute Management</strong>: set and retrieve named attributes that are forwarded
 *     to coprocessors and the server</li>
 * <li><strong>Operation Identification</strong>: assign a string id used in HBase's slow-query and
 *     tracing facilities</li>
 * <li><strong>Priority Control</strong>: hint the region server's request scheduler about the
 *     relative importance of this operation</li>
 * <li><strong>Automatic Conversion</strong>: supported Java values are encoded as byte arrays
 *     by {@link HBaseExecutor}</li>
 * </ul>
 *
 * <p><b>Usage Examples:</b></p>
 * <pre>{@code
 * AnyGet anyOperation = AnyGet.of("user123");
 *
 * // Set custom attributes
 * anyOperation.setAttribute("client.version", "1.0.0")
 *             .setAttribute("request.type", "batch")
 *             .setId("user-session-12345")
 *             .setPriority(100);
 *
 * // Retrieve attributes
 * byte[] version = anyOperation.getAttribute("client.version");
 * Map<String, byte[]> allAttrs = anyOperation.getAttributesMap();
 * }</pre>
 *
 * @param <AOWA> the concrete subtype of {@code AnyOperationWithAttributes}; declared so fluent
 *               setters can return {@code AOWA} and preserve the concrete type during chaining
 * @see AnyOperation
 * @see OperationWithAttributes
 * @see <a href="https://hbase.apache.org/devapidocs/index.html">Apache HBase Java API Documentation</a>
 */
abstract class AnyOperationWithAttributes<AOWA extends AnyOperationWithAttributes<AOWA>> extends AnyOperation<AOWA> {

    /**
     * Constructs a new {@code AnyOperationWithAttributes} that delegates to the supplied HBase
     * {@link OperationWithAttributes}. The wrapped operation is stored in the superclass
     * {@link AnyOperation#op} field.
     *
     * @param owa the HBase {@link OperationWithAttributes} to wrap; must not be {@code null}
     * @throws IllegalArgumentException if {@code owa} is {@code null}
     */
    protected AnyOperationWithAttributes(final OperationWithAttributes owa) throws IllegalArgumentException {
        super(owa);
    }

    private OperationWithAttributes owa() {
        return (OperationWithAttributes) op;
    }

    /**
     * Returns the raw byte-array value of the attribute with the given name. Attributes are
     * named byte-array properties attached to HBase operations and forwarded to the server (and
     * to any coprocessors / filters). Callers that wrote the attribute via
     * {@link #setAttribute(String, Object)} will need to decode the bytes back to the original
     * type themselves.
     *
     * @param name the name of the attribute to retrieve; {@code null} handling is delegated to the
     *             underlying {@link OperationWithAttributes}, which is not validated here
     * @return the attribute value as a byte array, or {@code null} if no attribute with the given
     *         name is set
     * @see #setAttribute(String, Object)
     * @see #getAttributesMap()
     */
    public byte[] getAttribute(final String name) {
        return owa().getAttribute(name);
    }

    /**
     * Returns the full attribute map for this operation. Keys are attribute names; values are the
     * raw byte-array payloads. The returned map does not permit structural changes, but its array
     * values are the live arrays held by HBase; mutating an array changes the operation. Callers
     * should treat both the map and its values as read-only and use
     * {@link #setAttribute(String, Object)} for updates.
     *
     * @return a {@link Map} of attribute name to byte-array value; never {@code null} but may be
     *         empty when no attributes have been set
     * @see #getAttribute(String)
     * @see #setAttribute(String, Object)
     */
    public Map<String, byte[]> getAttributesMap() {
        return owa().getAttributesMap();
    }

    /**
     * Sets or replaces an attribute on this operation. The {@code value} is converted to a byte
     * array via {@link HBaseExecutor#toRawBytes(Object)} before being stored. Byte arrays are
     * passed through, {@link java.nio.ByteBuffer} values contribute their remaining bytes,
     * strings use UTF-8, and other values are encoded from their Abacus string representation; a present value wrapper
     * ({@code Optional}, {@code Nullable}, {@code Holder}) is encoded as the value it holds, so a wrapped {@code byte[]} is
     * stored as its raw bytes (an empty attribute value for a wrapped empty array). An attribute is never escaped the way a
     * cell of a wrapper-of-{@code byte[]} property is.
     *
     * <p><strong>Common use cases:</strong></p>
     * <ul>
     * <li>Client identification and version tracking</li>
     * <li>Request correlation and tracing</li>
     * <li>Custom coprocessor parameters</li>
     * <li>Operation metadata and annotations</li>
     * </ul>
     *
     * @param name the attribute name; null/blank handling is delegated to the underlying
     *             {@link OperationWithAttributes}, which is not validated here
     * @param value the attribute value, converted to bytes via {@link HBaseExecutor#toRawBytes(Object)}.
     *              A {@code null} value is forwarded as a {@code null} byte array, which per the
     *              {@link OperationWithAttributes#setAttribute(String, byte[])} contract removes
     *              any attribute previously stored under {@code name}. An empty value wrapper such as
     *              {@code Optional.empty()} or an empty {@code Nullable} converts to {@code null} bytes
     *              and so removes the attribute too.
     * @return this instance, to allow fluent method chaining
     * @throws RuntimeException if converting {@code value} to bytes invokes a failing string conversion
     * @see #getAttribute(String)
     * @see HBaseExecutor#toRawBytes(Object)
     */
    public AOWA setAttribute(final String name, final Object value) throws RuntimeException {
        // WHY raw: an attribute is read back as its bytes (getAttribute), never through the legacy-text decoding of a cell, so
        // the cell escape of toValueBytes (a wrapped empty array as "[]", a wrapped "[]" as "[91, 93]") must not apply.
        owa().setAttribute(name, HBaseExecutor.toRawBytes(value));

        return (AOWA) this;
    }

    /**
     * Returns the operation identifier set via {@code setId(String)}. HBase echoes the id in
     * its slow-operation log, which makes it useful for correlating client-side traces with
     * server-side log entries.
     *
     * @return the operation identifier, or {@code null} if none has been set
     * @see #setId(String)
     */
    public String getId() {
        return owa().getId();
    }

    /**
     * Sets a string identifier on this operation. The id is recorded by HBase and surfaces in
     * its slow-operation log entries, which makes it useful for:
     * <ul>
     * <li><strong>Slow-query analysis</strong>: locating server-side log entries for an operation</li>
     * <li><strong>Request tracing</strong>: correlating client requests with server-side activity</li>
     * <li><strong>Debugging</strong>: distinguishing operations issued from different call sites</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * AnyGet operation = AnyGet.of("user123");
     *
     * // Class.method format for debugging
     * operation.setId("UserService.getUserProfile");
     *
     * // UUID for unique tracking
     * operation.setId(UUID.randomUUID().toString());
     *
     * // Custom format with context
     * operation.setId("batch-user-updates-" + System.currentTimeMillis());
     *
     * // Edge: a null id is rejected.
     * operation.setId(null);   // throws IllegalArgumentException
     * }</pre>
     *
     * @param id the identifier to assign; must not be {@code null}, so this method cannot clear an id
     *           once set ({@code setAttribute(OperationWithAttributes.ID_ATRIBUTE, null)} removes it)
     * @return this instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code id} is {@code null}
     * @see #getId()
     */
    public AOWA setId(final String id) throws IllegalArgumentException {
        N.checkArgNotNull(id, cs.id);

        owa().setId(id);

        return (AOWA) this;
    }

    /**
     * Returns the priority hint set on this operation. The region-server request scheduler may
     * use the value to order or throttle operations; the exact semantics depend on the server
     * configuration.
     *
     * @return the priority value previously set via {@link #setPriority(int)}, or HBase's
     *         {@code HConstants.PRIORITY_UNSET} sentinel when none has been set on this operation
     * @see #setPriority(int)
     */
    public int getPriority() {
        return owa().getPriority();
    }

    /**
     * Sets a priority hint on this operation. Higher values indicate higher priority; the
     * region-server request scheduler may use the value to order or throttle operations when
     * resources are constrained. The actual interpretation depends on server configuration.
     *
     * <p>Priority values share HBase's scheduler namespace; applications should use values that
     * are compatible with the target cluster's scheduler configuration rather than assuming
     * application-specific numeric bands.</p>
     *
     * @param priority the HBase priority value to assign; higher values generally indicate higher priority
     * @return this instance, to allow fluent method chaining
     * @see #getPriority()
     */
    public AOWA setPriority(final int priority) {
        owa().setPriority(priority);

        return (AOWA) this;
    }
}
