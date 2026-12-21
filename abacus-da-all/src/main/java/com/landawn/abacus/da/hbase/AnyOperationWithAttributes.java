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
 * Provides the fluent attribute, identifier and priority methods shared by {@link AnyQuery} and
 * {@link AnyMutation}. HBase forwards attributes as bytes. The caller chooses how to decode them.
 * The operation identifier helps correlate a request with its slow-operation log entry.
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

    // Every final wrapper binds AOWA to its own class. The recursive bound preserves that type
    // for callers, but Java still types "this" as the base class inside the shared setters.
    @SuppressWarnings("unchecked")
    final AOWA self() {
        return (AOWA) this;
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
     * Sets or replaces an operation attribute using a raw byte-array value. This overload bypasses
     * value conversion and stores the supplied array directly on the wrapped HBase
     * {@link OperationWithAttributes}; a {@code null} value clears any attribute previously stored
     * under {@code name}.
     *
     * @param name the attribute name; must not be {@code null}
     * @param value the attribute value as a raw byte array; may be {@code null} to clear it
     * @return this instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code name} is {@code null}
     * @see #getAttribute(String)
     * @see #setAttribute(String, Object)
     */
    public AOWA setAttribute(final String name, final byte[] value) throws IllegalArgumentException {
        N.checkArgNotNull(name, "name");

        owa().setAttribute(name, value);

        return self();
    }

    /**
     * Sets or replaces an operation attribute. A {@code byte[]} is stored by reference. A
     * {@link java.nio.ByteBuffer} contributes a copy of its remaining bytes without moving its position.
     * Strings use UTF-8 and other values use their Abacus string representation. Nested value wrappers
     * are unwrapped before conversion. An empty byte array is a real attribute value, even inside
     * a wrapper. Attributes do not use the legacy text escaping of binary cell values.
     *
     * @param name the attribute name; must not be {@code null}
     * @param value the attribute value, converted to raw bytes (see {@link HBaseExecutor}).
     *              A {@code null} value is forwarded as a {@code null} byte array, which per the
     *              {@link OperationWithAttributes#setAttribute(String, byte[])} contract removes
     *              any attribute previously stored under {@code name}. An empty value wrapper such as
     *              {@code Optional.empty()} or an empty {@code Nullable} converts to {@code null} bytes
     *              and so removes the attribute too.
     * @return this instance, to allow fluent method chaining
     * @throws IllegalArgumentException if {@code name} is {@code null} or a chain of value wrappers contains a cycle
     * @throws RuntimeException if a value cannot be converted to its string representation
     * @see #getAttribute(String)
     * @see #setAttribute(String, byte[])
     */
    public AOWA setAttribute(final String name, final Object value) throws IllegalArgumentException, RuntimeException {
        N.checkArgNotNull(name, "name");

        // WHY raw: an attribute is read back as its bytes (getAttribute), never through the legacy-text decoding of a cell, so
        // the cell escape of toValueBytes (a wrapped empty array as "[]", a wrapped "[]" as "[91, 93]") must not apply.
        owa().setAttribute(name, HBaseExecutor.toRawBytes(value));

        return self();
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

        return self();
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

        return self();
    }
}
