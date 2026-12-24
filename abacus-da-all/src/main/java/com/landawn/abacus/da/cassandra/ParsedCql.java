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

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlText.findClosingCqlQuote;
import static com.landawn.abacus.da.cassandra.CqlText.skipBlockComment;
import static com.landawn.abacus.da.cassandra.CqlText.skipDollarQuoted;
import static com.landawn.abacus.da.cassandra.CqlText.skipLineComment;
import static com.landawn.abacus.da.cassandra.CqlText.skipQuoted;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

import com.landawn.abacus.annotation.SuppressFBWarnings;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolFactory;
import com.landawn.abacus.pool.Poolable;
import com.landawn.abacus.pool.PoolableAdapter;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.SK;
import com.landawn.abacus.util.Strings;

/**
 * Immutable parsed CQL text and parameter metadata, with caching through {@link #parse(String)}.
 *
 * <p>For statements whose first non-comment token is {@code SELECT}, {@code INSERT}, {@code UPDATE},
 * {@code DELETE}, {@code MERGE}, or {@code BEGIN} (case-insensitive), this class counts positional
 * placeholders and converts supported named placeholders to {@code ?}. Other statements receive
 * only surrounding-whitespace and trailing-semicolon normalization in their parameterized form.
 * Parsing collects binding metadata; it does not bind values, prepare statements, or validate
 * Cassandra CQL grammar. See {@link #parameterizedCql()} for normalization rules and marker limitations.</p>
 *
 * <p>A {@code ParsedCql} captures only the parsed form of a statement: the original CQL, the
 * parameterized CQL, the named-parameter mapping and the parameter count. Statement-level
 * metadata (such as {@code timeout} or {@code consistency} attributes loaded from XML) is
 * <em>not</em> held here; it is owned by {@link CqlMapper}, keyed by statement id. See
 * {@link CqlMapper#getAttributes(String)}.</p>
 *
 * <h2>Key Features</h2>
 * <ul>
 * <li><strong>Multi-format Parameter Support:</strong>
 *     <ul>
 *     <li>Positional parameters: {@code SELECT * FROM users WHERE id = ?}</li>
 *     <li>Named parameters: {@code SELECT * FROM users WHERE id = :userId}</li>
 *     <li>MyBatis-style parameters: {@code SELECT * FROM users WHERE id = #{userId}}</li>
 *     </ul>
 * </li>
 * <li><strong>Parsed-statement caching:</strong>
 *     <ul>
 *     <li>Reuse of cached results for identical raw CQL text</li>
 *     <li>Built-in cache eviction and TTL policies (see the Caching Strategy section below)</li>
 *     <li>Entry-count and input-length limits on cache retention</li>
 *     </ul>
 * </li>
 * <li><strong>Prepared-statement support:</strong>
 *     <ul>
 *     <li>Automatic parameter normalization</li>
 *     <li>Consistent positional binding for supported placeholder styles</li>
 *     <li>Validation of malformed or mixed placeholder styles</li>
 *     </ul>
 * </li>
 * </ul>
 *
 * <h2>Parameter Binding Styles</h2>
 *
 * <h3>1. Positional Parameters (JDBC-style)</h3>
 * <pre>{@code
 * String cql = "SELECT name, email FROM users WHERE id = ? AND status = ?";
 * ParsedCql parsed = ParsedCql.parse(cql);
 * // Parameters bound by position: [userId, "active"]
 * }</pre>
 *
 * <h3>2. Named Parameters (Native Cassandra-style)</h3>
 * <pre>{@code
 * String cql = "SELECT name, email FROM users WHERE id = :userId AND status = :status";
 * ParsedCql parsed = ParsedCql.parse(cql);
 * // Parameterized CQL: SELECT name, email FROM users WHERE id = ? AND status = ?
 * // Parameter mapping: {0: "userId", 1: "status"}; values are supplied separately
 * }</pre>
 *
 * <h3>3. MyBatis-style Parameters</h3>
 * <pre>{@code
 * String cql = "SELECT name, email FROM users WHERE id = #{userId} AND status = #{status}";
 * ParsedCql parsed = ParsedCql.parse(cql);
 * // Converted to: SELECT name, email FROM users WHERE id = ? AND status = ?
 * // With parameter mapping: {0: "userId", 1: "status"}
 * }</pre>
 *
 * <h2>Caching Strategy</h2>
 * <p>The cache is keyed by the complete input string, before trimming. Its retention policy is:</p>
 *
 * <ul>
 * <li><strong>Cache Size:</strong> Up to 1,000 parsed statements</li>
 * <li><strong>Admission:</strong> inputs whose {@link String#length()} exceeds 4,096
 *     UTF-16 code units are parsed without a cache lookup or insertion; surrounding whitespace counts toward this limit</li>
 * <li><strong>Eviction Sweep:</strong> an expiration sweep is scheduled every 60 seconds</li>
 * <li><strong>Max Live Time:</strong> 24 hours absolute TTL</li>
 * <li><strong>Max Idle Time:</strong> 24 hours since last access</li>
 * </ul>
 * <p>Capacity-based eviction may remove an entry before it expires. Concurrent misses for the same
 * text may parse independently and return distinct instances. Reference identity is not guaranteed;
 * use {@link #equals(Object)} to compare parsed statements by their trimmed original text.</p>
 *
 * <h2>Usage Examples</h2>
 * <pre>{@code
 * // Basic parsing
 * String cql = "INSERT INTO users (id, name, email) VALUES (?, ?, ?)";
 * ParsedCql parsed = ParsedCql.parse(cql);
 *
 * // Get the original CQL
 * String originalCql = parsed.originalCql();
 *
 * // Get the parameterized version (normalized)
 * String parameterizedCql = parsed.parameterizedCql();
 *
 * // Get parameter count
 * int paramCount = parsed.parameterCount();
 *
 * // Get named parameter mappings (if any)
 * Map<Integer, String> namedParams = parsed.namedParameters();
 * }</pre>
 *
 * <h2>Thread Safety</h2>
 * <p>The internal cache used by {@link #parse(String)} is thread-safe. The fields of an individual
 * {@code ParsedCql} instance (original CQL, parameterized CQL, named-parameter mapping, parameter
 * count) are immutable after construction, so an instance can be freely shared across threads.</p>
 *
 * <h2>Memory Management</h2>
 * <p>The class keeps parsed instances in a bounded keyed pool to avoid repeated parsing and
 * allocation. The pool manages retained entries through its configured eviction policies.</p>
 *
 * @see CqlMapper
 * @see CassandraExecutor
 * @see CassandraExecutorBase
 */
public final class ParsedCql {

    private static final int EVICT_TIME = 60 * 1000;

    private static final int LIVE_TIME = 24 * 60 * 60 * 1000;

    private static final int MAX_IDLE_TIME = 24 * 60 * 60 * 1000;

    // Admission limit on the raw input length, measured before trimming (so surrounding whitespace counts). Longer
    // statements still parse normally; they only bypass the cache lookup and insertion, which keeps the retained key
    // text bounded at roughly capacity * MAX_CACHEABLE_CQL_LENGTH characters.
    private static final int MAX_CACHEABLE_CQL_LENGTH = 4096;

    private static final String[] DATA_OPERATIONS = { SK.SELECT, SK.INSERT, SK.UPDATE, SK.DELETE, SK.MERGE, "BEGIN" };

    // CQL tokenizes punctuation separately from a preceding keyword, e.g. IN:ids or TTL#{seconds}.
    private static final String[] VALUE_KEYWORDS = { "IN", "TTL", "LIMIT", "TIMESTAMP", "SELECT", "JSON", "LIKE", "CONTAINS", "KEY", "OF", "BETWEEN", "AND" };

    // Retention is bounded by entry count and by MAX_CACHEABLE_CQL_LENGTH; no byte-measure budget is installed.
    // get() and put() are individually thread-safe, but a miss is not published atomically: concurrent misses for the
    // same key may each parse and return their own instance (see parse(String)).
    // null if the pool could not be created (JVM shutdown already in progress, see createCache); parsing is then uncached.
    private static final KeyedObjectPool<String, PoolableAdapter<ParsedCql>> pool = createCache(() -> PoolFactory.createKeyedObjectPool(1000, EVICT_TIME));

    private static final String KEEP_COMMENTS = "-- Keep comments";

    private final String cql;
    private final String parameterizedCql;
    private final ImmutableMap<Integer, String> namedParameters;
    private final int parameterCount;

    private ParsedCql(final String cql) {
        this.cql = cql.trim();

        final int start = skipTrivia(this.cql, 0, false);

        if (!isDataOperation(this.cql, start)) {
            // DDL bodies may contain arbitrary source code. Leave them intact and avoid scanning or copying them.
            parameterizedCql = stripTrailingSemicolons(Strings.stripToEmpty(this.cql));
            parameterCount = 0;
            namedParameters = ImmutableMap.empty();
            return;
        }

        final MarkerScanner scanner = new MarkerScanner(this.cql);
        parameterizedCql = scanner.scan(start);
        parameterCount = scanner.count;
        namedParameters = scanner.names == null ? ImmutableMap.empty() : ImmutableMap.wrap(scanner.names);
    }

    private static boolean isDataOperation(final String cql, final int start) {
        for (final String keyword : DATA_OPERATIONS) {
            final int end = start + keyword.length();

            if (cql.regionMatches(true, start, keyword, 0, keyword.length())) {
                // A quoted column/table can follow a keyword without intervening whitespace.
                return end == cql.length() || isSeparator(cql.charAt(end)) || cql.charAt(end) == '"' || cql.charAt(end) == '\'' || cql.startsWith("$", end)
                        || keyword.equals(SK.SELECT) && cql.charAt(end) == ':';
            }
        }

        return false;
    }

    private static boolean isSeparator(final char ch) {
        return switch (ch) {
            case '?', ',', ';', '(', ')', '[', ']', '{', '}', '=', '>', '<', '+', '-', '*', '/', '%', '&', '|', '~', '!', '@', '^', '#', '`' -> true;
            default -> Character.isWhitespace(ch);
        };
    }

    private static boolean startsLineComment(final String cql, final int index) {
        return cql.startsWith("--", index) || cql.startsWith("//", index);
    }

    /** Returns the first character after whitespace and comments, leaving retained block comments for the caller. */
    private static int skipTrivia(final String cql, int index, final boolean keepComments) {
        final int len = cql.length();
        final boolean beforeStatement = index == 0;

        while (index < len) {
            if (Character.isWhitespace(cql.charAt(index))) {
                index++;
            } else if (startsLineComment(cql, index)) {
                index = skipLineComment(cql, index, len) + 1;
            } else if (!keepComments && cql.startsWith("/*", index)) {
                // A comment-only input has no operation to normalize. Once scanning a data operation,
                // dropping an unclosed comment could turn a malformed DELETE into a broader valid one.
                index = beforeStatement ? skipBlockComment(cql, index, len) + 1 : blockCommentEnd(cql, index);
            } else {
                break;
            }
        }

        return index;
    }

    /** Returns the first position after a complete block comment in a recognized statement. */
    private static int blockCommentEnd(final String cql, final int index) {
        final int close = cql.indexOf("*/", index + 2);
        if (close < 0) {
            throw new IllegalArgumentException("Invalid CQL: unclosed CQL block comment at index " + index);
        }
        return close + 2;
    }

    /**
     * Scans CQL directly. A general SQL tokenizer gives brackets, backticks, hash signs and backslashes different
     * meanings and can hide real bind markers. Keep the source intact until the first edit, then append unchanged
     * spans between edits. Canonical positional statements need neither a token list nor a second copy of their text.
     */
    private static final class MarkerScanner {
        private final String cql;
        private final int length;
        private final boolean keepComments;
        private StringBuilder output;
        private int copyFrom;

        // Only braces make ':' ambiguous. Within a brace entry, '{' means key or set element, ':' means value.
        // Nested tuples, calls and subscripts temporarily suspend the enclosing key/value rule.
        private StringBuilder containers;
        private char previous;
        private char style;
        private int count;
        private Map<Integer, String> names;

        MarkerScanner(final String cql) {
            this.cql = cql;
            length = cql.length();
            keepComments = cql.regionMatches(true, 0, KEEP_COMMENTS, 0, KEEP_COMMENTS.length());
        }

        String scan(final int operationStart) {
            // Retained block comments before the first keyword must also appear in the output.
            copyFrom = keepComments ? 0 : operationStart;
            int index = copyFrom;

            while (index < length) {
                final char ch = cql.charAt(index);

                // Most of a statement is names, keywords and numbers. None of them can start a token handled below.
                if (isAsciiWordChar(ch)) {
                    previous = ch;
                    index++;
                } else if (Character.isWhitespace(ch) || startsLineComment(cql, index) || (!keepComments && cql.startsWith("/*", index))) {
                    final int end = skipTrivia(cql, index, keepComments);

                    // Treat removed comments as whitespace, so adjacent words and operators cannot merge.
                    if (index == 0 || end == length) {
                        replace(index, end, "");
                    } else if (end > index + 1 || ch != ' ') {
                        replace(index, end, " ");
                    }

                    index = end;
                } else if (ch == '\'' || ch == '"') {
                    index = skipQuoted(cql, index, ch) + 1;
                    previous = ch;
                } else if (cql.startsWith("$$", index)) {
                    index = skipDollarQuoted(cql, index) + 1;
                    previous = '$';
                } else if (cql.startsWith("/*", index)) {
                    index = blockCommentEnd(cql, index);
                } else if (ch == '?') {
                    record('?', null);
                    previous = '?';
                    index++;
                } else if (ch == '#' && cql.startsWith("#{", index) && (previous == '?' || markerBoundary(index))) {
                    index = myBatisMarker(index);
                    previous = '?';
                } else if (ch == ':') {
                    index = colon(index);
                } else {
                    updateContainer(ch);
                    previous = ch;
                    index++;
                }
            }

            final String text = output == null ? cql.substring(copyFrom) : output.append(cql, copyFrom, length).toString();
            return stripTrailingSemicolons(text);
        }

        private static boolean isAsciiWordChar(final char ch) {
            return ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_';
        }

        private void replace(final int start, final int end, final String replacement) {
            if (output == null) {
                output = new StringBuilder(Math.min(length, 4096));
            }

            output.append(cql, copyFrom, start).append(replacement);
            copyFrom = end;
        }

        private void record(final char markerStyle, final String name) {
            if (style != 0 && style != markerStyle) {
                throw new IllegalArgumentException("Cannot mix parameter styles ('?', ':propName', '#{propName}') in the same CQL statement: " + cql);
            }

            style = markerStyle;

            if (name != null) {
                if (names == null) {
                    names = new HashMap<>(4);
                }

                names.put(count, name);
            }

            count++;
        }

        private char container() {
            return containers == null || containers.isEmpty() ? 0 : containers.charAt(containers.length() - 1);
        }

        private void updateContainer(final char ch) {
            if (ch == '{') {
                if (containers == null) {
                    containers = new StringBuilder();
                }

                containers.append(ch);
            } else if (containers != null && !containers.isEmpty()) {
                final char parent = container();

                if (ch == '[' || ch == '(') {
                    containers.append(ch);
                } else if ((ch == ')' && parent == '(') || (ch == ']' && parent == '[') || (ch == '}' && (parent == '{' || parent == ':'))) {
                    containers.setLength(containers.length() - 1);
                } else if (ch == ',' && parent == ':') {
                    containers.setCharAt(containers.length() - 1, '{');
                }
            }
        }

        /** Recognize markers at word boundaries, after a map separator, and after the CQL slice operator. */
        private boolean markerBoundary(final int index) {
            if (index == 0) {
                return true;
            }

            final char before = cql.charAt(index - 1);

            if (before == '}') {
                // Allow adjacent MyBatis markers. A colon glued to a closed marker is a separator only inside braces.
                return cql.charAt(index) == '#';
            }

            return isSeparator(before) || before == '\'' || before == '"' || (before == ':' && container() == ':')
                    || (before == '.' && index > 1 && cql.charAt(index - 2) == '.') || container() == 0 && followsValueKeyword(index);
        }

        // Never split a property such as maxLimit or treat the colon of a literal field {ttl:5} as a marker.
        private boolean followsValueKeyword(final int index) {
            for (final String keyword : VALUE_KEYWORDS) {
                final int start = index - keyword.length();
                if (start >= 0 && cql.regionMatches(true, start, keyword, 0, keyword.length()) && startsWord(start)) {
                    return true;
                }
            }
            return false;
        }

        /** Whether a word can start at {@code index}. A literal or quoted name can touch it, as in BETWEEN 'a'AND:b. */
        private boolean startsWord(final int index) {
            if (index == 0) {
                return true;
            }

            final char before = cql.charAt(index - 1);
            return isSeparator(before) || before == '"' || before == '\'' || (before == '$' && index > 1 && cql.charAt(index - 2) == '$');
        }

        private int colon(final int start) {
            final char parent = container();
            final boolean entryStart = parent == '{' && (previous == '{' || previous == ',');
            final char next = start + 1 < length ? cql.charAt(start + 1) : 0;

            if (parent == '{' && !entryStart && "+-*/%".indexOf(previous) < 0) {
                // This colon follows a key. A later colon in the same entry introduces a value marker,
                // even after a type hint, e.g. {f: (int) :x}. In {(1, 2):3} only the separator is present.
                containers.setCharAt(containers.length() - 1, ':');
            } else if (markerBoundary(start) && next != '=') {
                // At the start of a set/map entry, only an identifier can introduce a key marker. Keep malformed
                // literal text such as {1: 2, :3} or a bare double colon before whitespace or '}' unchanged.
                if ((entryStart && !(Character.isLetter(next) || next == '_' || next == '"'))
                        || (parent == ':' && cql.charAt(start - 1) == ':' && (Character.isWhitespace(next) || next == '}'))) {
                    previous = ':';
                    return start + 1;
                }

                final int end = nativeNameEnd(start, parent == '{');

                if (end > start + 1) {
                    record(':', cql.substring(start + 1, end));
                    replace(start, end, "?");
                    previous = '?';
                    return end;
                }
            }

            previous = ':';
            return start + 1;
        }

        /** Returns the exclusive end of a native marker. */
        private int nativeNameEnd(final int start, final boolean mapKey) {
            int end = start + 1;

            if (end < length && (cql.charAt(end) == '\'' || cql.charAt(end) == '"')) {
                // A missing closing quote must not make the remainder of the query part of the name.
                // Replacing that entire span with '?' can silently remove a WHERE or IF predicate.
                final int closingQuote = findClosingCqlQuote(cql, end, length, cql.charAt(end));
                if (closingQuote < 0) {
                    throw new IllegalArgumentException("Invalid named parameter: unclosed quoted parameter name at index " + start);
                }
                if (closingQuote == end + 1) {
                    throw new IllegalArgumentException(
                            "Invalid named parameter: " + cql.substring(start, closingQuote + 1) + ". Parameter name cannot be empty.");
                }
                end = closingQuote + 1;
            } else {
                while (end < length) {
                    final char ch = cql.charAt(end);

                    // An adjacent MyBatis marker starts a new token even without whitespace.
                    if (isSeparator(ch) || (mapKey && ch == ':' && end > start + 1) || cql.startsWith("..", end) || cql.startsWith("#{", end)) {
                        break;
                    }

                    if (ch == '\'' || ch == '"') {
                        final int quoteEnd = skipQuoted(cql, end, ch) + 1;
                        throw new IllegalArgumentException("Invalid named parameter: " + cql.substring(start, quoteEnd)
                                + ". An unquoted parameter name cannot contain ' or \"; a string literal or quoted identifier glued to a named parameter is not valid CQL.");
                    }

                    if (cql.startsWith("$$", end)) {
                        final int dollarEnd = skipDollarQuoted(cql, end) + 1;
                        throw new IllegalArgumentException("Invalid named parameter: " + cql.substring(start, dollarEnd)
                                + ". A dollar-quoted string literal glued to a named parameter is not valid CQL.");
                    }

                    end++;
                }
            }

            if (end < length && cql.charAt(end) == '`') {
                throw new IllegalArgumentException("Invalid named parameter: " + cql.substring(start, end)
                        + "`...`. Backtick-quoted parameter names are not supported in CQL; write the name unquoted, for example :name.");
            }

            if (end == start + 1) {
                throw new IllegalArgumentException(
                        "Invalid named parameter: :. Parameter name cannot be empty; write the name right after the ':' (as in :id), with no space between.");
            }

            if (cql.charAt(start + 1) == ':') {
                throw new IllegalArgumentException("Invalid named parameter: " + cql.substring(start, end)
                        + ". Parameter name cannot start with ':'; write the name right after a single ':' (as in :id).");
            }

            return end;
        }

        /** Only an unquoted comma starts metadata, and a quoted key such as <code>props['&#125;']</code> cannot end the marker. */
        private int myBatisMarker(final int start) {
            final int nameStart = start + 2;
            int segmentStart = nameStart;
            int nameEnd = -1;
            StringBuilder nameParts = null;

            for (int i = nameStart; i < length; i++) {
                final char ch = cql.charAt(i);

                if (ch == '\'' || ch == '"') {
                    i = skipQuoted(cql, i, ch);
                } else if (cql.startsWith("$$", i)) {
                    i = skipDollarQuoted(cql, i);
                } else if (startsLineComment(cql, i) || cql.startsWith("/*", i)) {
                    if (nameEnd < 0) {
                        if (nameParts == null) {
                            nameParts = new StringBuilder();
                        }

                        nameParts.append(cql, segmentStart, i).append(' ');
                    }

                    i = cql.startsWith("/*", i) ? skipBlockComment(cql, i, length) : skipLineComment(cql, i, length);

                    if (nameEnd < 0) {
                        segmentStart = i + 1;
                    }
                } else if (ch == ',' && nameEnd < 0) {
                    nameEnd = i;
                } else if (ch == '}') {
                    final int end = nameEnd < 0 ? i : nameEnd;
                    final String name = (nameParts == null ? cql.substring(segmentStart, end) : nameParts.append(cql, segmentStart, end).toString()).strip();

                    if (name.isEmpty()) {
                        throw new IllegalArgumentException("Invalid named parameter: " + cql.substring(start, i + 1) + ". Parameter name cannot be empty.");
                    }

                    record('#', name);
                    replace(start, i + 1, "?");
                    return i + 1;
                }
            }

            throw new IllegalArgumentException("Malformed iBatis/MyBatis parameter: missing closing '}' for token starting with '#{' in CQL: " + cql);
        }
    }

    /**
     * Removes all trailing semicolons (and any whitespace between or around them) so that {@code "... ;"},
     * {@code "... ;;"} and {@code "... ; ;"} all produce the same parameterized form.
     */
    private static String stripTrailingSemicolons(final String cql) {
        int endIdx = cql.length();

        while (endIdx > 0) {
            final char ch = cql.charAt(endIdx - 1);

            if (ch == ';' || Character.isWhitespace(ch)) {
                endIdx--;
            } else {
                break;
            }
        }

        return endIdx == cql.length() ? cql : cql.substring(0, endIdx);
    }

    /**
     * Parses a CQL statement, reusing a cached result when available.
     *
     * <p>Inputs of at most 4,096 UTF-16 code units are eligible for the
     * 1,000-entry cache. The length check and cache lookup use the raw input, including surrounding
     * whitespace. Longer inputs are parsed directly without a cache lookup or insertion.</p>
     *
     * <p>On a cache hit, this method returns the retained, unexpired instance. On a miss, it parses
     * the input and attempts to cache the new result. Concurrent misses for identical text may return
     * distinct but equal instances; eviction and expiration can also cause reparsing. Callers must not
     * rely on reference identity. See {@link #equals(Object)} for value equality. Once the JVM has begun
     * shutting down, the cache may be closed or absent; statements are then parsed without caching.</p>
     *
     * <p>Empty and whitespace-only inputs are accepted and produce empty normalized CQL with zero parameters.
     * Recognized data operations are processed as described in {@link #parameterizedCql()}; this method
     * does not validate the full CQL grammar.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ParsedCql parsed = ParsedCql.parse("SELECT * FROM users WHERE id = :userId;");
     * parsed.parameterizedCql();       // "SELECT * FROM users WHERE id = ?"
     * parsed.parameterCount();         // 1
     * parsed.namedParameters().get(0); // "userId"
     *
     * ParsedCql.parse(null);                                    // throws IllegalArgumentException
     * ParsedCql.parse("SELECT * FROM u WHERE a = ? AND b = :x"); // throws: mixed parameter styles
     * ParsedCql.parse("SELECT * FROM u WHERE id = #{}");         // throws: empty parameter name
     * }</pre>
     *
     * @param cql the non-null CQL text; the untrimmed string is used as the cache key when eligible
     * @return an immutable parsed result, newly created or retrieved from the cache
     * @throws IllegalArgumentException if {@code cql} is null; if a recognized data operation contains an empty
     *         named placeholder (including {@code :""} or {@code :''}), a native named placeholder whose name starts
     *         with {@code ':'} ({@code ::}, {@code ::foo}, {@code {f:::}}), a native named placeholder that is
     *         backtick-quoted or whose name runs into a backtick ({@code :`x`}, {@code :x`y`}, {@code {f::`x`}}) or,
     *         unquoted, into a string literal, dollar-quoted string literal, or quoted identifier
     *         ({@code :x'a'}, {@code :x"a"}, {@code :x$$a$$}, {@code :$$a$$}), mixed parameter styles (markers between
     *         backticks count, since a backtick is ordinary text in CQL), an unclosed quoted parameter name or block
     *         comment, or a MyBatis placeholder missing its closing brace
     */
    public static ParsedCql parse(final String cql) throws IllegalArgumentException {
        N.checkArgNotNull(cql, cs.cql);

        return parse(cql, pool);
    }

    /**
     * Returns the instance cached in {@code cache} for {@code cql}, parsing and caching it on a miss.
     *
     * <p>The cache is only an optimization: a {@code null} cache, or one that is closed (the pool closes itself from a
     * JVM shutdown hook), is treated as a miss and the statement is parsed without being retained, so CQL issued by
     * other shutdown hooks still parses instead of failing with the pool's {@link IllegalStateException}.</p>
     *
     * @param cql the non-null CQL text, used untrimmed as the cache key
     * @param cache the cache to consult and fill, or {@code null} to parse without caching
     * @return the cached instance, or a newly parsed one
     * @throws IllegalArgumentException if the statement is rejected by parameter detection (see {@link #parse(String)})
     */
    static ParsedCql parse(final String cql, final KeyedObjectPool<String, PoolableAdapter<ParsedCql>> cache) throws IllegalArgumentException {
        // Admission: an oversized input is parsed directly and is neither looked up nor retained.
        if (cache == null || cql.length() > MAX_CACHEABLE_CQL_LENGTH) {
            return new ParsedCql(cql);
        }

        ParsedCql result = cachedValue(cql, cache);

        if (result != null) {
            return result;
        }

        result = new ParsedCql(cql);

        if (!cache.isClosed()) {
            try {
                cache.put(cql, Poolable.wrap(result, LIVE_TIME, MAX_IDLE_TIME));
            } catch (final IllegalStateException e) {
                // Closed concurrently (JVM shutdown): return the parsed instance uncached.
            }
        }

        return result;
    }

    /** Returns the live cached instance, or {@code null} on a miss, including a cache closed at JVM shutdown. */
    private static ParsedCql cachedValue(final String cql, final KeyedObjectPool<String, PoolableAdapter<ParsedCql>> cache) {
        if (cache.isClosed()) {
            return null;
        }

        try {
            final PoolableAdapter<ParsedCql> w = cache.get(cql);
            return w == null ? null : w.value();
        } catch (final IllegalStateException e) {
            return null; // closed concurrently (JVM shutdown): treat as a miss
        }
    }

    /**
     * Creates the parse cache, or returns {@code null} if it cannot be created. Creating a pool registers a JVM shutdown
     * hook, which the runtime refuses once shutdown has begun ({@code IllegalStateException: Shutdown in progress}, or an
     * {@code ExceptionInInitializerError} when the pool classes are initialized then). Letting that escape this class's
     * static initializer would leave {@code ParsedCql} unusable ({@code NoClassDefFoundError}) when its first use happens
     * inside a shutdown hook. Fall back to uncached parsing on pool initialization failures. Propagate VM errors.
     *
     * @param factory creates the pool
     * @return the pool, or {@code null} if the factory threw a {@link RuntimeException} or {@link LinkageError}
     */
    static KeyedObjectPool<String, PoolableAdapter<ParsedCql>> createCache(final Supplier<KeyedObjectPool<String, PoolableAdapter<ParsedCql>>> factory) {
        try {
            return factory.get();
        } catch (final RuntimeException | LinkageError e) {
            return null;
        }
    }

    /**
     * Returns the original CQL statement (with leading and trailing whitespace trimmed).
     *
     * <p>This method returns the CQL statement as it was provided to the parser, after
     * applying {@link String#trim()} to the input. Internal formatting,
     * whitespace, and the original parameter placeholders ({@code ?}, {@code :name},
     * {@code #{name}}) are preserved, as are any trailing semicolons (which are only stripped from
     * the parameterized form). This is useful for logging, debugging, or when you
     * need to preserve the original query format.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ParsedCql.parse("   SELECT * FROM u WHERE id = ?   ").originalCql(); // returns "SELECT * FROM u WHERE id = ?" (trimmed)
     * ParsedCql.parse("SELECT * FROM u WHERE id = :userId").originalCql(); // returns "SELECT * FROM u WHERE id = :userId" (placeholders kept)
     * ParsedCql.parse("SELECT id FROM u WHERE id = ?;").originalCql();     // returns "SELECT id FROM u WHERE id = ?;" (trailing ';' kept)
     * }</pre>
     *
     * @return the trimmed original CQL statement string
     */
    public String originalCql() {
        return cql;
    }

    /**
     * Returns the normalized CQL text with recognized named placeholders replaced by {@code ?}.
     *
     * <p>This method returns the processed version of the CQL statement where:</p>
     * <ul>
     * <li>For recognized data operations, named parameters ({@code :name}) are converted to {@code ?}</li>
     * <li>For recognized data operations, MyBatis-style parameters ({@code #{name}}) are converted to {@code ?}</li>
     * <li>For recognized data operations, comments are treated as whitespace. Each run of whitespace outside quoted
     *     literals, quoted identifiers, and dollar-quoted ({@code $$...$$}) string constants is collapsed to a single space; the
     *     contents of these quoted regions are kept verbatim (a statement that starts
     *     with {@code -- Keep comments}, ignoring case, keeps its block comments verbatim and unscanned)</li>
     * <li>Leading and trailing whitespace is stripped</li>
     * <li>All trailing semicolons (and any whitespace between or around them) are removed</li>
     * </ul>
     * <p>Inside CQL string literals and quoted identifiers, doubled quotes escape the quote character;
     * backslashes are ordinary characters and are preserved without escaping the following quote.</p>
     * <p>In a recognized data operation, an unterminated quoted marker name or block comment is rejected.
     * Normalizing either as though it extended to the end of the statement could remove a predicate.</p>
     * <p>Only CQL comments ({@code --}, {@code //} and block comments) are removed. CQL has no {@code #} comments, so a
     * {@code #} that does not open a MyBatis marker is kept as ordinary text, and markers after it on the same line are
     * still counted: {@code DELETE FROM t WHERE k = ? # AND c = ?} keeps its text and has two parameters (Cassandra
     * rejects the {@code #} when the statement is prepared). A statement that starts with such a {@code #} is not a
     * recognized data operation.</p>
     * <p>CQL has no backtick quoting either: outside string literals, dollar-quoted constants and comments a {@code `} is
     * ordinary text, and markers between backticks are still counted, so {@code a = :a AND b = `?`} is rejected for mixing
     * parameter styles. A native named marker that is backtick-quoted or whose name runs into a backtick ({@code :`x`},
     * {@code :x`y`}, {@code `:x`}, {@code ::`x`}, {@code {f::`x`}}) is rejected with an {@link IllegalArgumentException}
     * (Cassandra would reject the backtick when the statement is prepared); a marker separated from a backtick by
     * whitespace ({@code :x `y`}) is not. Inside a MyBatis
     * marker, backticks are part of the property name: {@code #{a`b}} and {@code #{`x`}} contribute the names
     * {@code a`b} and {@code `x`} (the whole marker is replaced by {@code ?}, so no backtick reaches Cassandra).
     * Likewise, a native named marker whose unquoted name runs into a string literal, dollar-quoted string literal, or
     * quoted identifier glued to it ({@code :x'a'}, {@code :x"a"}, {@code :x$$a$$}, {@code :$$a$$}, {@code {f: :x'a'}},
     * {@code {f::x'a'}}), starts with {@code ':'} ({@code ::}, {@code ::foo}, {@code {f:::}}), or has an empty quoted
     * name ({@code :""}, {@code :''}) is rejected with an {@link IllegalArgumentException} instead of taking the
     * literal or stray colon into its name; a non-empty quoted name such as {@code :"x"} is not affected.</p>
     * <p>Statements whose first keyword is not a recognized data operation are not scanned for
     * placeholders; only surrounding whitespace and trailing semicolons are removed.</p>
     *
     * <p>Markers may follow a keyword that introduces a value without a space, for example {@code IN:ids},
     * {@code LIMIT:count}, {@code BETWEEN:low AND:high} or {@code TTL#{seconds}}. Such markers participate in the same mixed-style checks
     * as space-separated markers.</p>
     *
     * <p>Markers inside list literals and subscripts are handled like any other marker: for example
     * {@code l + [:a, :b]}, {@code m[:k] = :v}, the slice {@code m[:from..:to]} and {@code l + [#{a}]} become
     * {@code l + [?, ?]}, {@code m[?] = ?}, {@code m[?..?]} and {@code l + [?]}, respectively. Every
     * {@code ?} inside {@code [...]} is included in {@link #parameterCount()}.</p>
     *
     * <p>MyBatis markers inside braces are recognized after the opening brace, a field separator, whitespace, or
     * {@code ,}, including {@code {street:#{street}}} and {@code {#{k,jdbcType=VARCHAR}:#{v}}}. Markers in quoted text
     * remain unchanged, and mixing MyBatis and native parameter styles is rejected even without separating whitespace.</p>
     * <p>MyBatis property names are trimmed. An unquoted comma starts optional metadata, so
     * {@code #{ userId, jdbcType=BIGINT }} contributes the name {@code userId}, while
     * {@code #{props['a,b']}} contributes {@code props['a,b']} to {@link #namedParameters()}.</p>
     *
     * <p>Inside braces, a native named marker ({@code :name}) is recognized when it follows a map/UDT field
     * separator ({@code {street: :street}}, {@code {street::street}}), follows an arithmetic operator
     * ({@code +}, {@code -}, {@code *}, {@code /} or {@code %}; for example <code>&#123;f: 1 + :x&#125;</code>,
     * <code>&#123;'a': -:x&#125;</code> or the second marker of <code>&#123;f: :x - :y&#125;</code>), sits directly
     * inside a {@code [...]} or {@code (...)} nested in the braces (for example the tuple in {@code {loc: (:lat, :lon)}}),
     * or starts an entry of the literal, directly after its <code>&#123;</code> or a {@code ,}, as a map key or set
     * element whose name starts with a letter, {@code _} or {@code "}: <code>tags + &#123;:tag&#125;</code>,
     * <code>&#123;:a, :b&#125;</code>, <code>&#123;:k: 'v'&#125;</code> and <code>&#123;'a': 1, :k::v&#125;</code> become
     * <code>tags + &#123;?&#125;</code>, <code>&#123;?, ?&#125;</code>, <code>&#123;?: 'v'&#125;</code> and
     * <code>&#123;'a': 1, ?:?&#125;</code>.</p>
     *
     * <p>A marker following a type hint in a field or map value, such as {@code {f: (int) :x}}, is
     * recognized because the entry already has a key separator. The colon following a tuple key
     * in {@code {(1, 2) :3}} is the separator and is kept. The parser does not resolve type names
     * to distinguish a type hint on a map key or set element from a parenthesized key.</p>
     *
     * <p>Marker recognition does not verify whether Cassandra accepts a marker in that location. Callers use
     * this text for statement preparation; grammar and server-version compatibility are outside this parser's scope.
     * Cassandra 5.0, for example, rejects any bind marker inside a list, set or map literal ("bind variables are not
     * supported inside collection literals"), while it accepts one in a UDT literal or a subscript ({@code m[?] = ?}).</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * // Named parameters converted to '?', trailing ';' removed
     * ParsedCql.parse("SELECT * FROM u WHERE name = :userName AND id = :userId;").parameterizedCql();
     * // returns "SELECT * FROM u WHERE name = ? AND id = ?"
     *
     * // MyBatis-style #{name} also converted to '?'
     * ParsedCql.parse("INSERT INTO u (id, name, email) VALUES (#{id}, #{name}, #{email})").parameterizedCql();
     * // returns "INSERT INTO u (id, name, email) VALUES (?, ?, ?)"
     *
     * // Positional parameters unchanged; trailing whitespace stripped
     * ParsedCql.parse("INSERT INTO u (id, name) VALUES (?, ?)  ").parameterizedCql();
     * // returns "INSERT INTO u (id, name) VALUES (?, ?)"
     *
     * // No parameters: returned as-is (after strip/semicolon handling)
     * ParsedCql.parse("SELECT * FROM u").parameterizedCql();
     * // returns "SELECT * FROM u"
     *
     * // Comments removed and whitespace runs collapsed, except inside string constants
     * ParsedCql.parse("SELECT *\n  FROM u -- note\n WHERE a = 'x   y' AND b = $$p   q$$").parameterizedCql();
     * // returns "SELECT * FROM u WHERE a = 'x   y' AND b = $$p   q$$"
     * }</pre>
     *
     * @return the normalized CQL text; empty if the input normalizes to an empty statement
     */
    public String parameterizedCql() {
        return parameterizedCql;
    }

    /**
     * Returns a mapping of parameter positions to their original names.
     *
     * <p>This method returns a map that associates each positional parameter index
     * with the original parameter name from the CQL statement. This mapping is essential
     * for binding named or MyBatis-style parameters to their correct positions in the
     * prepared statement.</p>
     *
     * <p>Indexes are zero-based and follow placeholder occurrence order. Repeated names have a separate
     * entry at each position; map iteration order is not specified. For example, two occurrences of
     * {@code :id} produce entries {@code 0 -> "id"} and {@code 1 -> "id"}.</p>
     *
     * <p>The map is empty for positional-only statements, statements without recognized placeholders,
     * and statement types whose placeholders are not scanned.</p>
     *
     * <p>A quoted native marker keeps its quotes: {@code :"userId"} contributes the name {@code "userId"},
     * double quotes included (the executors look named values up by that exact text).</p>
     *
     * <p>The returned map is unmodifiable; attempts to modify it throw
     * {@link UnsupportedOperationException}. It reflects the mapping computed at construction time.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * Map<Integer, String> m1 = ParsedCql.parse("SELECT * FROM u WHERE name = :userName AND status = :status").namedParameters();
     * m1.get(0);   // returns "userName"
     * m1.get(1);   // returns "status"
     *
     * Map<Integer, String> m2 = ParsedCql.parse("INSERT INTO u (id, name, email) VALUES (#{id}, #{name}, #{email})").namedParameters();
     * m2.get(0);   // returns "id"
     * m2.get(2);   // returns "email"
     *
     * // Positional-only parameters => empty map
     * ParsedCql.parse("SELECT * FROM u WHERE id = ? AND status = ?").namedParameters().isEmpty(); // returns true
     *
     * // No parameters at all => empty map
     * ParsedCql.parse("SELECT * FROM u").namedParameters().isEmpty();                             // returns true
     * }</pre>
     *
     * @return an immutable map from zero-based parameter position to name, without {@code :} or {@code #{...}} delimiters;
     *         empty if no named placeholders were recognized
     */
    public ImmutableMap<Integer, String> namedParameters() {
        return namedParameters;
    }

    /**
     * Returns the number of recognized parameter occurrences in the CQL statement.
     *
     * <p>For recognized data operations, this count represents the number of parameter placeholders
     * that need to be bound when executing the statement. It includes all supported types:
     * positional ({@code ?}), named ({@code :name}), and MyBatis-style ({@code #{name}}).</p>
     * <p>Each occurrence counts separately, including repeated occurrences of the same name. Marker-like
     * text inside quoted regions and comments is excluded. See {@link #parameterizedCql()} for marker limitations.</p>
     * <p>Other statement types are not scanned and therefore report zero.</p>
     *
     * <p>This count is essential for:</p>
     * <ul>
     * <li>Validating that the correct number of parameter values are provided</li>
     * <li>Allocating arrays for parameter binding</li>
     * <li>Iterating through parameter positions during binding</li>
     * </ul>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ParsedCql.parse("SELECT * FROM u WHERE id = ? AND status = ?").parameterCount();         // returns 2 (positional)
     * ParsedCql.parse("SELECT * FROM u WHERE id = :id AND status = :status").parameterCount(); // returns 2 (named)
     * ParsedCql.parse("SELECT * FROM u").parameterCount();                                     // returns 0 (no parameters)
     * ParsedCql.parse("CREATE TABLE t (id INT PRIMARY KEY)").parameterCount();                 // returns 0 (DDL: no parameter scanning)
     * }</pre>
     *
     * @return the number of recognized placeholders, always non-negative
     */
    public int parameterCount() {
        return parameterCount;
    }

    /**
     * Returns the hash code for this ParsedCql instance.
     *
     * <p>The hash code is computed from the original CQL after surrounding whitespace has been
     * trimmed, matching the definition used by {@link #equals(Object)}.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ParsedCql a = ParsedCql.parse("SELECT 1 FROM t WHERE id = ?");
     * ParsedCql b = ParsedCql.parse("SELECT 1 FROM t WHERE id = ?");
     * boolean sameHash = a.hashCode() == b.hashCode(); // true (same CQL text)
     * }</pre>
     *
     * @return hash code based on the original CQL statement
     */
    @Override
    public int hashCode() {
        return cql.hashCode();
    }

    /**
     * Indicates whether some other object is "equal to" this ParsedCql.
     *
     * <p>Two ParsedCql instances are considered equal if and only if their original CQL strings
     * are identical after leading and trailing whitespace is trimmed. Internal whitespace and
     * trailing semicolons remain significant.</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ParsedCql a = ParsedCql.parse("SELECT 1 FROM t WHERE id = ?");
     * ParsedCql b = ParsedCql.parse("SELECT 1 FROM t WHERE id = ?");
     * ParsedCql c = ParsedCql.parse("SELECT 1 FROM other WHERE id = ?");
     * a.equals(a);                              // returns true (same instance)
     * a.equals(b);                              // returns true (identical CQL text)
     * a.equals(c);                              // returns false (different CQL text)
     * a.equals("SELECT 1 FROM t WHERE id = ?"); // returns false (not a ParsedCql)
     * a.equals(null);                           // returns false
     * }</pre>
     *
     * @param obj the reference object with which to compare
     * @return {@code true} if this object represents the same CQL statement as the obj argument; false otherwise
     */
    @SuppressFBWarnings
    @Override
    public boolean equals(final Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj instanceof final ParsedCql other) {
            return cql.equals(other.cql);
        }

        return false;
    }

    /**
     * Returns a string representation of this ParsedCql instance.
     *
     * <p>The string representation includes the original CQL statement and the parameterized
     * version. This is primarily useful for debugging and logging purposes to understand how
     * the CQL was parsed and what parameters were extracted.</p>
     *
     * <p>The format is: {@code [cql] <original> [parameterizedCql] <normalized>}</p>
     *
     * <p><b>Usage Examples:</b></p>
     * <pre>{@code
     * ParsedCql.parse("SELECT id FROM t WHERE id = :uid").toString();
     * // returns "[cql] SELECT id FROM t WHERE id = :uid [parameterizedCql] SELECT id FROM t WHERE id = ?"
     *
     * ParsedCql.parse("SELECT id FROM t WHERE id = ?").toString();
     * // returns "[cql] SELECT id FROM t WHERE id = ? [parameterizedCql] SELECT id FROM t WHERE id = ?"
     * }</pre>
     *
     * @return a detailed string representation of this ParsedCql instance
     */
    @Override
    public String toString() {
        return "[cql] " + cql + " [parameterizedCql] " + parameterizedCql;
    }
}
