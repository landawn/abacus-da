/*
 * Copyright (C) 2026 HaiYang Li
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

package com.landawn.abacus.da.cassandra;

import com.landawn.abacus.annotation.Internal;

/**
 * Reports a value that a UDT field rejects (text that is not base64 for a {@code blob} field, a day outside the range of a CQL
 * {@code date}), or map entries written with the same key. It starts with the rejection's own message. Passed up through each
 * enclosing UDT field, it is named by the field's path from the UDT being written ({@code inner.data}), and finally by the bind
 * parameter. Callers should catch {@link IllegalArgumentException}.
 */
@Internal
public final class UdtFieldValueException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    /** Dotted path from the enclosing UDT to the rejected value, or {@code null} before a field is associated with it. */
    private final String fieldPath;

    /** Original reason for rejection, without the field path or bind parameter description. */
    private final String detail;

    /**
     * Creates the rejection of a value whose field path is not known yet.
     *
     * @param message why the value is rejected
     * @param cause underlying failure, or {@code null}
     */
    public UdtFieldValueException(final String message, final Throwable cause) {
        this(null, message, message, cause);
    }

    private UdtFieldValueException(final String fieldPath, final String detail, final String message, final Throwable cause) {
        super(message, cause);
        this.fieldPath = fieldPath;
        this.detail = detail;
    }

    /**
     * Returns this rejection as that of an enclosing UDT field.
     *
     * @param fieldName name of the field whose value was being written
     * @param udtName name of the UDT that has the field
     * @return a new exception whose field path starts with {@code fieldName}
     */
    public UdtFieldValueException ofField(final String fieldName, final String udtName) {
        final String path = fieldPath == null ? fieldName : fieldName + "." + fieldPath;

        return new UdtFieldValueException(path, detail, "the value of UDT field '" + path + "' of " + udtName + " is rejected: " + detail, getCause());
    }

    /**
     * Returns this rejection with a description of the bind parameter.
     *
     * @param prefix text to put before the message
     * @return a new exception
     */
    public UdtFieldValueException withPrefix(final String prefix) {
        return new UdtFieldValueException(fieldPath, detail, prefix + getMessage(), getCause());
    }
}
