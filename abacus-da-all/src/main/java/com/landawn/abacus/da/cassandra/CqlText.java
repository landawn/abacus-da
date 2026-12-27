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

/**
 * CQL lexical boundaries shared by the builder and the bind-marker parser. Skip methods return the inclusive
 * index of the last consumed character, or the last available character for an unterminated region.
 * A doubled quote escapes the quote character. Backslashes and backticks have no escaping role in CQL.
 */
final class CqlText {
    private CqlText() {
    }

    /**
     * Tracks map and UDT fields for both property mapping and bind-marker parsing.
     * A brace entry starts with a key or a set member. Calls, tuples and subscripts temporarily
     * suspend the outer entry's rules. Callers skip quoted text, comments and marker bodies.
     */
    static final class BraceContext {
        private final StringBuilder stack = new StringBuilder();

        char container() {
            return stack.isEmpty() ? 0 : stack.charAt(stack.length() - 1);
        }

        void update(final char ch) {
            if (ch == '{') {
                stack.append(ch);
            } else if (!stack.isEmpty()) {
                final char parent = container();

                if (ch == '[' || ch == '(') {
                    stack.append(ch);
                } else if ((ch == ')' && parent == '(') || (ch == ']' && parent == '[') || (ch == '}' && (parent == '{' || parent == ':'))) {
                    stack.setLength(stack.length() - 1);
                } else if (ch == ',' && parent == ':') {
                    stack.setCharAt(stack.length() - 1, '{');
                }
            }
        }

        /** Consumes a colon after a key. A subsequent colon in the same entry can introduce a bind marker. */
        boolean consumeSeparator(final char previous) {
            if (container() == '{' && previous != '{' && previous != ',' && "+-*/%".indexOf(previous) < 0) {
                stack.setCharAt(stack.length() - 1, ':');
                return true;
            }
            return false;
        }
    }

    /** Returns the closing quote in the given range or {@code -1} if the string or identifier is unterminated. */
    static int findClosingCqlQuote(final CharSequence cql, int index, final int toIndex, final char quoteChar) {
        for (index++; index < toIndex; index++) {
            if (cql.charAt(index) == quoteChar) {
                if (index + 1 < toIndex && cql.charAt(index + 1) == quoteChar) {
                    index++;
                } else {
                    return index;
                }
            }
        }

        return -1;
    }

    static int skipQuoted(final CharSequence cql, final int index, final char quoteChar) {
        return skipQuoted(cql, index, cql.length(), quoteChar);
    }

    static int skipQuoted(final CharSequence cql, final int index, final int toIndex, final char quoteChar) {
        final int closingIndex = findClosingCqlQuote(cql, index, toIndex, quoteChar);
        return closingIndex < 0 ? toIndex - 1 : closingIndex;
    }

    /** Skips a CQL dollar-quoted string ({@code $$...$$}). */
    static int skipDollarQuoted(final CharSequence cql, final int index) {
        return skipDollarQuoted(cql, index, cql.length());
    }

    /** Skips a CQL dollar-quoted string ({@code $$...$$}) within the specified range. */
    static int skipDollarQuoted(final CharSequence cql, final int index, final int toIndex) {
        final int closingIndex = indexOf(cql, "$$", index + 2, toIndex);
        return closingIndex < 0 ? toIndex - 1 : closingIndex + 1;
    }

    /**
     * Skips a CQL {@code --} or {@code //} line comment within the specified range. Returns the index of the {@code \r} or
     * {@code \n} that ends the comment (callers decide whether that line break is kept), or {@code toIndex - 1} if the
     * comment runs to the end of the range.
     */
    static int skipLineComment(final CharSequence cql, int index, final int toIndex) {
        for (index += 2; index < toIndex; index++) {
            final char ch = cql.charAt(index);

            if (ch == '\r' || ch == '\n') {
                return index;
            }
        }

        return toIndex - 1;
    }

    /** Skips a CQL block comment within the specified range. */
    static int skipBlockComment(final CharSequence cql, final int index, final int toIndex) {
        final int closingIndex = indexOf(cql, "*/", index + 2, toIndex);
        return closingIndex < 0 ? toIndex - 1 : closingIndex + 1;
    }

    /**
     * Returns the last index of the quoted literal, quoted identifier, {@code $$} string or comment that starts at
     * {@code index} (an unclosed one runs to the end of the range), or {@code -1} if none starts there.
     */
    static int skipQuotedOrComment(final CharSequence cql, final int index, final int toIndex) {
        final char ch = cql.charAt(index);

        if (ch == '\'' || ch == '"') {
            return skipQuoted(cql, index, toIndex, ch);
        }

        if ((ch != '$' && ch != '-' && ch != '/') || index + 1 >= toIndex) {
            return -1;
        }

        final char next = cql.charAt(index + 1);

        if (ch == next) {
            return ch == '$' ? skipDollarQuoted(cql, index, toIndex) : skipLineComment(cql, index, toIndex);
        }

        return ch == '/' && next == '*' ? skipBlockComment(cql, index, toIndex) : -1;
    }

    static int indexOf(final CharSequence cql, final String token, final int fromIndex, final int toIndex) {
        if (cql instanceof final String text) {
            return text.indexOf(token, fromIndex, toIndex);
        }

        for (int i = fromIndex; i + token.length() <= toIndex; i++) {
            if (matchesAt(cql, token, i, toIndex)) {
                return i;
            }
        }

        return -1;
    }

    static boolean matchesAt(final CharSequence cql, final String token, final int index, final int toIndex) {
        if (index + token.length() > toIndex) {
            return false;
        }

        for (int i = 0; i < token.length(); i++) {
            if (cql.charAt(index + i) != token.charAt(i)) {
                return false;
            }
        }

        return true;
    }
}
