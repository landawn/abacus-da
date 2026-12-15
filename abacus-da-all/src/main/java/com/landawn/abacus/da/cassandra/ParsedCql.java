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

import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

import com.landawn.abacus.annotation.SuppressFBWarnings;
import com.landawn.abacus.da.cs;
import com.landawn.abacus.pool.KeyedObjectPool;
import com.landawn.abacus.pool.PoolFactory;
import com.landawn.abacus.pool.Poolable;
import com.landawn.abacus.pool.PoolableAdapter;
import com.landawn.abacus.query.SqlParser;
import com.landawn.abacus.util.ImmutableMap;
import com.landawn.abacus.util.N;
import com.landawn.abacus.util.Objectory;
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
 * <li><strong>Admission:</strong> inputs whose {@link String#length()} exceeds {@value #MAX_CACHEABLE_CQL_LENGTH}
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

    private static final Set<String> opSqlPrefixSet = N.asSet(SK.SELECT, SK.INSERT, SK.UPDATE, SK.DELETE, SK.MERGE, "BEGIN");

    // Retention is bounded by entry count and by MAX_CACHEABLE_CQL_LENGTH; no byte-measure budget is installed.
    // get() and put() are individually thread-safe, but a miss is not published atomically: concurrent misses for the
    // same key may each parse and return their own instance (see parse(String)).
    // null if the pool could not be created (JVM shutdown already in progress, see createCache); parsing is then uncached.
    private static final KeyedObjectPool<String, PoolableAdapter<ParsedCql>> pool = createCache(() -> PoolFactory.createKeyedObjectPool(1000, EVICT_TIME));

    private static final String PREFIX_OF_NAMED_PARAMETER = ":";

    private static final char _PREFIX_OF_NAMED_PARAMETER = PREFIX_OF_NAMED_PARAMETER.charAt(0);

    private static final String LEFT_OF_IBATIS_NAMED_PARAMETER = "#{";

    // SqlParser reads '[' as the start of a bracket-quoted identifier or array subscript and keeps the whole group as
    // ONE token, which hides the bind markers inside CQL list literals and subscripts ("l + [?, ?]", "m[:k]") and, for
    // a group that does not start with a marker, may end it at a ']' inside a string literal and swallow the rest of
    // the statement. Outside quoted/dollar-quoted regions and comments, '[' and ']' are therefore replaced by a pair of
    // unused non-ASCII characters (private-use characters are tried first; see BracketMask.of), which the mask's
    // tokenizer treats as single-character separators, and restored on append. The mask characters must not occur
    // anywhere in the statement (not even inside a literal or comment), or a real character would be mistaken for a
    // masked one.
    private static final char DEFAULT_MASKED_LEFT_BRACKET = (char) 0xE000; // Unicode private-use area

    private static final char DEFAULT_MASKED_RIGHT_BRACKET = (char) 0xE001;

    // SqlParser also reads a '#' that does not open a MyBatis "#{" marker as a MySQL hash comment and drops the rest of the
    // line. CQL has no '#' comments ('#' is not valid CQL outside literals and comments), so that turned invalid CQL into a
    // different, WIDER statement: "DELETE FROM t WHERE k = ? # AND c = ?" became "DELETE FROM t WHERE k = ?". Such a bare
    // '#' is masked like the brackets (a third unused character, a single-character separator, restored on append), so
    // the text reaches Cassandra unchanged and is rejected there.
    private static final char DEFAULT_MASKED_HASH = (char) 0xE002;

    // SqlParser also treats '`' as a MySQL backtick-quoted identifier opener, which swallows placeholders until the next '`'
    // (or EOF) and hides mixed parameter styles. CQL has no backtick quotes, so '`' outside literals and comments is masked too.
    private static final char DEFAULT_MASKED_BACKTICK = (char) 0xE003;

    private static final char FAST_PROBE_PRIVATE_USE_LIMIT = (char) 0xE02F;

    private static final char LAST_PRIVATE_USE_CHAR = (char) 0xF8FF;

    private static final SqlParser.Tokenizer CQL_TOKENIZER = SqlParser.tokenizer(SqlParser.TokenizerConfig.builder()
            .withSeparator("..")
            .withoutSeparator("?-")
            .withoutSeparator("?|")
            .withoutSeparator("?&")
            .withoutSeparator("?#")
            .withoutSeparator("?-|")
            .withoutSeparator("?||")
            .build());

    private static final BracketMask DEFAULT_BRACKET_MASK = new BracketMask(DEFAULT_MASKED_LEFT_BRACKET, DEFAULT_MASKED_RIGHT_BRACKET, DEFAULT_MASKED_HASH,
            DEFAULT_MASKED_BACKTICK);

    private final String cql;

    private final String parameterizedCql;

    private final ImmutableMap<Integer, String> namedParameters;

    private final int parameterCount;

    /** Cached hash code, preserving the single-element {@code java.util.Objects.hash(cql)} value without a varargs array. */
    private final int hashCode;

    /**
     * Constructs a new ParsedCql instance by parsing the given CQL statement.
     *
     * <p>This constructor trims surrounding statement whitespace and, in the parameterized form,
     * removes trailing semicolons. For recognized data operations, it also detects and normalizes
     * parameter placeholders for prepared statement execution. It validates supported placeholder
     * forms and combinations, but does not validate Cassandra CQL grammar.</p>
     *
     * <p>The constructor identifies and processes different types of operations:</p>
     * <ul>
     * <li><strong>Data operations:</strong> SELECT, INSERT, UPDATE, DELETE, MERGE, and Cassandra
     *     {@code BEGIN ... BATCH} statements (parameter processing applied)</li>
     * <li><strong>Other statements:</strong> any statement whose first non-comment token does not match one of the
     *     keywords above, ignoring case (for example DDL such as CREATE, ALTER, or DROP), receives only
     *     statement-level normalization; placeholder scanning is skipped</li>
     * </ul>
     *
     * <p>Parameter processing includes:</p>
     * <ul>
     * <li>Detection of positional parameters ({@code ?})</li>
     * <li>Named parameter conversion ({@code :name} → {@code ?})</li>
     * <li>MyBatis-style parameter conversion ({@code #{name}} → {@code ?})</li>
     * <li>Parameter counting, name mapping, and rejection of mixed placeholder styles</li>
     * </ul>
     *
     * @param cql the non-null raw CQL statement to parse
     * @throws IllegalArgumentException if a recognized data operation contains a named placeholder with an empty name,
     *         a native named placeholder that is backtick-quoted or whose name runs into a backtick ({@code :`x`},
     *         {@code :x`y`}, {@code {f::`x`}}), a native named placeholder whose unquoted name runs into a string literal or
     *         quoted identifier ({@code :x'a'}, {@code :x"a"}, {@code {f::x'a'}}), mixes parameter styles ({@code ?},
     *         {@code :name}, {@code #{name}}; markers between backticks count, since a backtick is ordinary text in CQL), or
     *         contains a MyBatis placeholder missing its closing brace; also if brackets, backticks, or a {@code #} that does
     *         not open a MyBatis marker require masking but fewer than four unused mask characters are available
     */
    private ParsedCql(final String cql) throws IllegalArgumentException {
        this.cql = cql.trim();
        Map<Integer, String> localNamedParameters = null;
        hashCode = 31 + this.cql.hashCode();

        // SqlParser does not know CQL dollar-quoted string constants ($$...$$): it would collapse whitespace inside
        // them and treat quote characters, "--", "#" or "/*" inside them as literal/comment starts. Each complete
        // constant is therefore replaced by an opaque placeholder before tokenization and restored when appended.
        // Ordinary quoted CQL literals treat backslashes as data; double them temporarily for the SQL tokenizer.
        // Collection brackets, bare '#' and '`' are masked too (see BracketMask), with private-use characters that the
        // statement does not contain.
        final boolean hasBrackets = this.cql.indexOf('[') >= 0 || this.cql.indexOf(']') >= 0;
        BracketMask bracketMask = hasBrackets ? BracketMask.of(this.cql) : null;

        if (hasBrackets && bracketMask == null) {
            // Without a mask, markers inside [...] would be silently lost; fail loudly rather than mis-bind.
            throw new IllegalArgumentException(
                    "Cannot parse a CQL statement with brackets that contains every candidate bracket-mask character (U+E000-U+F8FF and all other usable non-ASCII characters)");
        }

        // DDL does not use the tokenized body. Keep the mask-exhaustion check above for compatibility,
        // but avoid masking/copying large function bodies merely to classify their leading keyword.
        if (hasNonOperationPrefix(this.cql)) {
            parameterizedCql = stripTrailingSemicolons(Strings.stripToEmpty(this.cql));
            parameterCount = 0;
            namedParameters = ImmutableMap.empty();
            return;
        }

        if (bracketMask == null && (hasBareHash(this.cql) || this.cql.indexOf('`') >= 0)) {
            // Unmasked, SqlParser would drop a bare '#' and the rest of its line as a MySQL hash comment (see DEFAULT_MASKED_HASH)
            // or swallow everything until the next '`' (or EOF) as a MySQL backtick-quoted identifier.
            bracketMask = BracketMask.of(this.cql);

            if (bracketMask == null) {
                throw new IllegalArgumentException(
                        "Cannot parse a CQL statement with '#' or '`' that contains every candidate mask character (U+E000-U+F8FF and all other usable non-ASCII characters)");
            }
        }

        final List<String> dollarQuotedStrings = this.cql.contains("$$") ? new ArrayList<>(2) : List.of();
        final String maskedCql = maskCqlStrings(removeDoubleSlashComments(this.cql), dollarQuotedStrings, bracketMask);
        final List<String> words = (bracketMask == null ? CQL_TOKENIZER : bracketMask.tokenizer).tokenize(maskedCql);
        final boolean isOpSqlPrefix = isOpSqlPrefix(words);

        int type = 0; // bit mask: 1 - '?', 2 - ':propName', 4 - '#{propName}'

        if (isOpSqlPrefix) {
            int countOfParameter = 0;
            final StringBuilder sb = Objectory.createStringBuilder();

            try {
                // [0] is the current {...} depth; [1] is 1 while scanning a $$...$$ string across tokens.
                final int[] literalState = new int[2];
                // The open '{' / '[' / '(' literals, subscripts, tuples and argument lists, innermost last (null when none can open).
                final StringBuilder openContainers = maskedCql.indexOf('{') >= 0 || maskedCql.indexOf('(') >= 0
                        || (bracketMask != null && maskedCql.indexOf(bracketMask.left) >= 0) ? new StringBuilder() : null;
                final TokenReader tokens = new TokenReader(words);

                while (tokens.hasNext()) {
                    String word = tokens.next(literalState);

                    if (word.startsWith("/*")) {
                        // A block comment is a token of its own only in SqlParser's "-- Keep comments" mode. Its text is
                        // not CQL: a '{', '[' or "$$" in it must not open a literal (which would hide every later marker),
                        // and a "::name" in it must not be rewritten into a marker.
                        sb.append(word);
                        continue;
                    }

                    final int prevCurlyDepth = literalState[0];
                    // Innermost open container is '[' or '(' (not a '{' literal), so a ':' here cannot be a field separator.
                    final boolean prevInsideNonLiteralContainer = openContainers != null && openContainers.length() > 0
                            && openContainers.charAt(openContainers.length() - 1) != '{';
                    // The token starts inside an unterminated dollar quote: nothing in it is a marker.
                    final boolean startsInDollarQuote = literalState[1] != 0;
                    final boolean dollarQuotedToken = updateLiteralState(literalState, openContainers, word, bracketMask);
                    // A '{' opened by this very token counts, so a self-contained single-field literal such as
                    // "{street::street}" (balanced braces => prevCurlyDepth and the post-token depth are both 0)
                    // is still recognized. A complete dollar-quoted constant is opaque numeric placeholder text here, so a
                    // marker after it remains visible; only an unterminated dollar quote (state[1] != 0) suppresses the scan.
                    final int embeddedMarkerIndex = literalState[1] == 0 && (prevCurlyDepth > 0 || word.indexOf('{') >= 0)
                            ? indexOfEmbeddedLiteralNamedParameter(word, prevCurlyDepth)
                            : -1;
                    // Inside braces, a ':name' token right after an arithmetic operator is a marker (see the native-marker
                    // branch below), and it may be a map KEY ("{-:k: 1}"), with SqlParser gluing the separator to it.
                    final boolean nativeMarkerAfterOperatorInBraces = prevCurlyDepth > 0 && tokens.followsArithmeticOperator();
                    // WHY: a ':name' token that starts an entry of a '{...}' literal, right after its '{' or a ',', is a map KEY
                    // or set ELEMENT marker ("{:k: 'v'}", "{'a': 1, :k: 2}", "tags + {:tag}"): a ':' there cannot be a
                    // key/value or field separator, which needs a key before it, and the CQL grammar accepts a bind marker
                    // there as it does for a map value or list element (both rewritten here). It was left in the CQL
                    // uncounted, so named binding never supplied its value. As after an operator, SqlParser may glue the
                    // key's separator and value to it (TokenReader splits a marker glued to the '{' into a token of its own).
                    final boolean nativeMarkerAtEntryStart = prevCurlyDepth > 0 && !prevInsideNonLiteralContainer && tokens.followsLiteralEntryStart()
                            && word.length() > 1 && word.charAt(0) == _PREFIX_OF_NAMED_PARAMETER && isLiteralEntryMarkerNameStart(word.charAt(1));
                    // Where a ':name' token may be a map key, its name ends before a glued key/value separator.
                    final boolean nativeMarkerMayBeMapKey = nativeMarkerAfterOperatorInBraces || nativeMarkerAtEntryStart;
                    // Where a ':name' token is a marker rather than literal syntax (see the native-marker branch below).
                    final boolean nativeMarkerPosition = prevCurlyDepth == 0 || prevInsideNonLiteralContainer || tokens.followsLiteralValueSeparator()
                            || tokens.followsArithmeticOperator() || nativeMarkerAtEntryStart;
                    // WHY: a ':name' token is skipped when it holds dollar-quoted text, but a marker ending a nested literal map
                    // key ("{{f: :x}:$$v$$}", masked ":x}:$$0$$}") or a map-key marker after an operator ("{-:k:$$v$$}") can
                    // have a complete dollar-quoted VALUE glued after its name, which left ":x" / ":k" in the CQL uncounted.
                    // As for "#{k}:$$v$$" (the MyBatis branch below), such a token is scanned when it does not start inside a dollar quote and its
                    // first "$$" lies after the marker name's end; a name that itself runs into "$$" is still never a marker.
                    final boolean nativeMarkerToken = !word.isEmpty() && word.charAt(0) == _PREFIX_OF_NAMED_PARAMETER
                            && (!dollarQuotedToken || (!startsInDollarQuote && isDollarQuoteAfterNativeMarkerName(word, nativeMarkerMayBeMapKey)));
                    // WHY: such a key may also carry its glued value marker ("{-:k::v}"), and so may a marker that ends a nested
                    // literal used as a map key ("{{f: :x}::v}", where the name ends at the '}'). The embedded branch would keep
                    // ":k" / ":x" as literal text, leaving that marker in the CQL uncounted, so the native-marker branch takes it.
                    final boolean nativeKeyWithEmbeddedValue = embeddedMarkerIndex > 0 && nativeMarkerToken && nativeMarkerPosition
                            && (nativeMarkerMayBeMapKey || word.lastIndexOf('}', embeddedMarkerIndex) > 0);
                    // Set when "field::name" markers left in the token are to be rewritten (see the loop after the branches).
                    boolean rewriteEmbeddedMarkers = false;

                    if (!dollarQuotedToken && word.equals(SK.QUESTION_MARK)) {
                        countOfParameter++;

                        type |= 1;
                    } else if (!startsInDollarQuote && word.startsWith(LEFT_OF_IBATIS_NAMED_PARAMETER)
                            && (!dollarQuotedToken || isDollarQuoteAfterFirstMarker(word))) {
                        // WHY: a map key glued to a dollar-quoted value ("{#{k}:$$v$$}", masked "#{k}:$$0$$") makes the whole token
                        // dollar quoted although the marker itself precedes the constant; skipping the token left "#{k}" in the CQL.
                        // Consume each marker and token once. Offsets avoid repeatedly copying the tail of
                        // adjacent markers; a builder is needed only when one marker spans several tokens.
                        int markerStart = 0;

                        while (word.startsWith(LEFT_OF_IBATIS_NAMED_PARAMETER, markerStart)) {
                            int rightBracketIndex = word.indexOf('}', markerStart + 2);
                            final String content;

                            if (rightBracketIndex >= 0) {
                                content = word.substring(markerStart + 2, rightBracketIndex);
                            } else {
                                final StringBuilder markerContent = new StringBuilder();
                                markerContent.append(word, markerStart + 2, word.length());

                                while (tokens.hasNext()) {
                                    word = tokens.next(literalState);

                                    if (word.startsWith("/*")) {
                                        // Block comments retained in "-- Keep comments" mode are unscanned and cannot close '#{...}'.
                                        continue;
                                    }

                                    updateLiteralState(literalState, openContainers, word, bracketMask);
                                    rightBracketIndex = word.indexOf('}');

                                    if (rightBracketIndex >= 0) {
                                        markerContent.append(word, 0, rightBracketIndex);
                                        break;
                                    }

                                    markerContent.append(word);
                                }

                                if (rightBracketIndex < 0) {
                                    throw new IllegalArgumentException(
                                            "Malformed iBatis/MyBatis parameter: missing closing '}' for token starting with '#{' in CQL: " + cql);
                                }

                                content = markerContent.toString();
                            }

                            // Restore the masked '[', ']', '#' and '`' characters and doubled backslashes inside quoted literals
                            // in property expressions such as #{ids[0]} or #{`x`}.
                            final String namedParameter = restoreParameterName(extractIbatisNamedParameter(content), bracketMask);

                            if (Strings.isEmpty(namedParameter)) {
                                // The content is masked text: show '#', '`', '[' and ']' as written, not their mask characters.
                                throw new IllegalArgumentException(
                                        "Invalid named parameter: #{" + restoreParameterName(content, bracketMask) + "}. Parameter name cannot be empty.");
                            }

                            if (localNamedParameters == null) {
                                localNamedParameters = new HashMap<>();
                            }

                            localNamedParameters.put(countOfParameter++, namedParameter);
                            sb.append(SK.QUESTION_MARK);
                            markerStart = rightBracketIndex + 1;
                            type |= 4;
                        }

                        word = word.substring(markerStart);

                        // A native named value glued to a MyBatis literal key remains in the tail
                        // ("#{k}::v" -> "::v"). Mark it so the common check rejects the mixed binding styles.
                        if (literalState[1] == 0 && (prevCurlyDepth > 0 || word.indexOf('{') >= 0)
                                && indexOfEmbeddedLiteralNamedParameter(word, prevCurlyDepth) >= 0) {
                            type |= 2;
                        }
                    } else if (embeddedMarkerIndex >= 0 && !nativeKeyWithEmbeddedValue) {
                        // Without whitespace, a UDT field separator and its named marker are tokenized together,
                        // for example "{street::street". Preserve the first ':' and replace only the marker (loop below).
                        rewriteEmbeddedMarkers = true;
                    } else if (nativeMarkerToken) {
                        // Inside a map/UDT literal, a ':' token is normally a key/value or field/value separator.
                        // A separate ':name' token immediately following that separator is nevertheless a genuine
                        // value bind marker (valid for UDT fields). Use prevCurlyDepth so a token such as ":2}" that
                        // closes an unspaced map literal is still treated as literal syntax rather than a parameter.
                        // Directly inside [...] or (...) (even one nested in braces, such as the tuple in
                        // "{loc: (:lat, :lon)}") a ':' cannot be a map/UDT separator.
                        // WHY: nor right after an arithmetic operator ("{f: 1 + :x}", "{'a': -:x}", the second marker of
                        // "{f: :x - :y}"): an operator needs a right operand, so the ':' token there is a marker, never a
                        // separator. Cassandra's grammar accepts a bind marker as that operand.
                        if (nativeMarkerPosition) {
                            if (word.length() == 1) {
                                // WHY: CQL has no backtick quoting, so a '`' is masked into a token separator and ":`x`" reaches
                                // here as a bare ":" followed by the masked backtick. Reject it as backtick quoting (the bare ':'
                                // would otherwise be reported as an empty name); read without the mask, SqlParser took "`x`" for a
                                // quoted identifier and the marker became a '?' named "`x`", a name no Map key or property matches.
                                if (isFollowedByBacktick(tokens, literalState, bracketMask)) {
                                    throw backtickGluedNamedParameter(word, bracketMask);
                                }

                                // WHY the hint: a name separated from its ':' (": k", which Cassandra itself reads as the marker k)
                                // reached here as a bare ':' too, and the message did not say how to write the marker.
                                throw new IllegalArgumentException("Invalid named parameter: " + word
                                        + ". Parameter name cannot be empty; write the name right after the ':' (as in :id), with no space between.");
                            } else {
                                // WHY: after an operator inside braces, or at the start of a literal entry, the marker may be a
                                // map KEY ("{-:k: 1}", "{1 * :k:2}", "{:k:'v'}") with the key/value separator (and an unspaced
                                // value) glued to it. Ending the name there keeps the separator in the CQL; otherwise ":k:"
                                // became the marker "k:" and the CQL "{-? 1}".
                                final int parameterNameEnd = nativeMarkerMayBeMapKey ? literalNamedParameterNameEnd(word) : namedParameterNameEnd(word, 1);

                                // WHY: a name that runs to the end of its token is glued to the masked backtick starting the next
                                // one (":x`y`", "::`x`", ":x::`y`", "{f: 1 + ::`x`}"). Without this check the marker would be named
                                // "x" / ":" / "x::" and the backtick text left in the CQL ("?`y`"), which Cassandra rejects at
                                // prepare; reject it like ":`x`".
                                if (parameterNameEnd == word.length() && isFollowedByBacktick(tokens, literalState, bracketMask)) {
                                    throw backtickGluedNamedParameter(word, bracketMask);
                                }

                                // WHY: SqlParser keeps a quote glued to the word before it, so a string literal or quoted
                                // identifier glued to a marker (:x'a', :x"a", {f: :x'a'}) arrived in the marker's token,
                                // and the unquoted name ran on into it: the literal vanished from the CQL ("a = ?") and became part
                                // of the parameter name ("x'a'"), so positional values ran a different statement and a Map was
                                // asked for a key it cannot hold. A quote right after a bind marker is a CQL syntax error.
                                if (isQuoteGluedNamedParameter(word, 1, parameterNameEnd)) {
                                    throw quoteGluedNamedParameter(word.substring(0, parameterNameEnd), bracketMask);
                                }

                                final String namedParameter = restoreParameterName(word.substring(1, parameterNameEnd), bracketMask);

                                if (Strings.isEmpty(namedParameter)) {
                                    throw new IllegalArgumentException("Invalid named parameter: " + word + ". Parameter name cannot be empty.");
                                }

                                if (localNamedParameters == null) {
                                    localNamedParameters = new HashMap<>();
                                }

                                localNamedParameters.put(countOfParameter++, namedParameter);

                                word = SK.QUESTION_MARK + word.substring(parameterNameEnd);

                                type |= 2;

                                // WHY: the rest of the token may hold a glued value marker after the separator: of a marker key
                                // ("{-:k::v}" -> "?::v}"), or, past the nested literal at whose '}' the name ends, of the
                                // enclosing map whose key that literal is ("{{f: :x}::v}" -> "?}::v}").
                                // WHY: not when the token ends inside a dollar quote it opened after the marker name
                                // ("{{f: :x}:$$a::b ..."): the "::b" there is quoted text, which the loop below cannot tell
                                // apart and made a marker. As for the embedded and MyBatis-tail scans, such a token's tail is
                                // left as written; a complete dollar-quoted value is masked and keeps state[1] at 0.
                                rewriteEmbeddedMarkers = word.length() > 1 && literalState[1] == 0;
                            }
                        }
                    }

                    // WHY: the glued form of the backtick case above. "{f::`x`}" reaches here as a token ending in the field
                    // separator plus a bare ':' ("{f::"), the masked backtick starting the next token, so neither marker scan
                    // sees a name and the statement would be passed on unchanged with no parameter. Reject it with the same
                    // message as ":`x`" (read without the backtick mask, it became "{f:?}" with a '?' named "`x`", a name no
                    // Map key or property matches).
                    if (literalState[0] > 0 && word.endsWith("::") && isFollowedByBacktick(tokens, literalState, bracketMask)) {
                        throw backtickGluedNamedParameter(PREFIX_OF_NAMED_PARAMETER, bracketMask);
                    }

                    // Rewrites each unspaced "field::name" marker in the token at brace depth > 0, left to right; a nested
                    // literal glued to an enclosing map's separator can carry more than one ("{{f::x}::v}").
                    while (rewriteEmbeddedMarkers) {
                        final int markerIndex = indexOfEmbeddedLiteralNamedParameter(word, prevCurlyDepth);

                        if (markerIndex < 0) {
                            break;
                        }

                        final int parameterNameEnd = namedParameterNameEnd(word, markerIndex + 2);

                        // WHY: the glued field form of ":x`y`" ("{f::x`y`}", "{-:k::x`y`}"): see the native-marker branch.
                        if (parameterNameEnd == word.length() && isFollowedByBacktick(tokens, literalState, bracketMask)) {
                            throw backtickGluedNamedParameter(word.substring(markerIndex + 1), bracketMask);
                        }

                        // WHY: the glued field form of ":x'a'" ("{f::x'a'}"): see the native-marker branch.
                        if (isQuoteGluedNamedParameter(word, markerIndex + 2, parameterNameEnd)) {
                            throw quoteGluedNamedParameter(word.substring(markerIndex + 1, parameterNameEnd), bracketMask);
                        }

                        final String namedParameter = restoreParameterName(word.substring(markerIndex + 2, parameterNameEnd), bracketMask);

                        if (Strings.isEmpty(namedParameter)) {
                            throw new IllegalArgumentException("Invalid named parameter in literal token: " + word);
                        }

                        if (localNamedParameters == null) {
                            localNamedParameters = new HashMap<>();
                        }

                        localNamedParameters.put(countOfParameter++, namedParameter);
                        word = word.substring(0, markerIndex + 1) + SK.QUESTION_MARK + word.substring(parameterNameEnd);
                        type |= 2;
                    }

                    if (Integer.bitCount(type) > 1) {
                        throw new IllegalArgumentException("Cannot mix parameter styles ('?', ':propName', '#{propName}') in the same CQL statement: " + cql);
                    }

                    appendRestoredCqlStrings(sb, word, dollarQuotedStrings, bracketMask);
                }

                final String normalized = stripTrailingSemicolons(Strings.stripToEmpty(sb.toString()));
                parameterizedCql = this.cql.equals(normalized) ? this.cql : normalized;
                parameterCount = countOfParameter;
            } finally {
                Objectory.recycle(sb);
            }
        } else {
            parameterizedCql = stripTrailingSemicolons(Strings.stripToEmpty(this.cql));
            parameterCount = 0;
        }

        this.namedParameters = localNamedParameters == null ? ImmutableMap.empty() : ImmutableMap.wrap(localNamedParameters);
    }

    /**
     * Updates brace/dollar-quote state and the stack of open <code>'&#123;'</code>/{@code '['}/{@code '('} containers
     * (innermost last; brackets appear here as the characters of {@code bracketMask}, and are not tracked when it is
     * {@code null}), and reports whether any part of this token is dollar quoted. {@code openContainers} is {@code null}
     * when the statement has no character that can open a container; the brace depth in {@code state[0]} is then still
     * tracked, but no container stack is kept.
     */
    private static boolean updateLiteralState(final int[] state, final StringBuilder openContainers, final String word, final BracketMask bracketMask) {
        boolean dollarQuotedToken = state[1] != 0;
        char quoteChar = 0; // 0 = outside any string/identifier literal; otherwise the opening quote character

        for (int i = 0, len = word.length(); i < len; i++) {
            final char ch = word.charAt(i);

            if (state[1] != 0) {
                if (ch == '$' && i + 1 < len && word.charAt(i + 1) == '$') {
                    dollarQuotedToken = true;
                    state[1] = 0;
                    i++;
                }
            } else if (quoteChar != 0) {
                // Inside a quoted string/identifier literal: '{' and '}' are data, not map/UDT-literal delimiters.
                // SqlParser keeps a quoted literal as a single token (with its quotes), recognizing both doubled-quote
                // ('', "") and backslash escaping, so we mirror that here to find the real closing quote.
                if (ch == '\\') {
                    i++; // skip the backslash-escaped character
                } else if (ch == quoteChar) {
                    if (i + 1 < len && word.charAt(i + 1) == quoteChar) {
                        i++; // a doubled quote ('' or "") is an escaped quote; stay inside the literal
                    } else {
                        quoteChar = 0; // closing quote
                    }
                }
            } else if (ch == '\'' || ch == '"') {
                quoteChar = ch;
            } else if (ch == '$' && i + 1 < len && word.charAt(i + 1) == '$') {
                dollarQuotedToken = true;
                state[1] = 1;
                i++;
            } else if (ch == '{') {
                state[0]++;

                if (openContainers != null) {
                    openContainers.append('{');
                }
            } else if (ch == '}' && state[0] > 0) {
                state[0]--;

                if (openContainers != null) {
                    final int index = openContainers.lastIndexOf("{");
                    openContainers.setLength(index < 0 ? 0 : index); // also drops any '[' / '(' left unclosed inside the braces
                }
            } else if (openContainers != null && ch == '(') {
                openContainers.append('(');
            } else if (openContainers != null && ch == ')' && openContainers.length() > 0 && openContainers.charAt(openContainers.length() - 1) == '(') {
                openContainers.setLength(openContainers.length() - 1);
            } else if (openContainers != null && bracketMask != null && ch == bracketMask.left) {
                openContainers.append('[');
            } else if (openContainers != null && bracketMask != null && ch == bracketMask.right && openContainers.length() > 0
                    && openContainers.charAt(openContainers.length() - 1) == '[') {
                openContainers.setLength(openContainers.length() - 1);
            }
        }

        return dollarQuotedToken;
    }

    /**
     * Returns {@code true} if the first {@code $$} of a token that starts with a MyBatis marker follows that marker's closing
     * brace, so the dollar-quoted text is glued after the marker rather than inside it.
     */
    private static boolean isDollarQuoteAfterFirstMarker(final String word) {
        final int closeIndex = word.indexOf('}', LEFT_OF_IBATIS_NAMED_PARAMETER.length());

        return closeIndex > 0 && word.indexOf("$$") > closeIndex;
    }

    /**
     * Returns {@code true} if the first {@code $$} of a token that starts with a native {@code :name} marker lies at or after
     * the end of that marker's name (as the native-marker branch computes it: {@link #literalNamedParameterNameEnd(String)}
     * for a possible map key after an arithmetic operator inside braces or at the start of a literal entry, otherwise
     * {@link #namedParameterNameEnd(String, int)}),
     * so the dollar-quoted text is glued after the marker rather than part of its name.
     */
    private static boolean isDollarQuoteAfterNativeMarkerName(final String word, final boolean mayBeMapKey) {
        final int nameEnd = mayBeMapKey ? literalNamedParameterNameEnd(word) : namedParameterNameEnd(word, 1);

        return nameEnd > 1 && word.indexOf("$$") >= nameEnd;
    }

    /**
     * Finds the first ':' in an unspaced literal field/value separator plus named marker
     * ({@code field::name}).
     *
     * <p>The brace depth is tracked <i>within</i> the token, starting from {@code startDepth} (the depth
     * before this token). Testing the depth at the marker itself — rather than the depth before or after
     * the whole token — is what lets a self-contained literal such as {@code "{street::street}"}, whose
     * braces balance inside one token, be recognized just like the multi-token <code>"&#123;street::street"</code>
     * form. Braces inside quoted literals are not counted, so a string such as <code>"'a&#123;b'"</code> cannot
     * raise the depth. A {@code ::} followed by a dollar-quoted constant ({@code f::$$v$$}), or by an unquoted name that runs
     * into one ({@code f::v$$w$$}), carries no marker.</p>
     *
     * @param word the token to scan
     * @param startDepth the map/UDT literal brace depth in effect before this token
     * @return the index of the separator ':' preceding the marker, or -1 if this token carries none
     */
    private static int indexOfEmbeddedLiteralNamedParameter(final String word, final int startDepth) {
        char quoteChar = 0;
        int depth = startDepth;

        for (int i = 0, len = word.length() - 1; i < len; i++) {
            final char ch = word.charAt(i);

            if (quoteChar != 0) {
                if (ch == '\\') {
                    i++;
                } else if (ch == quoteChar) {
                    if (i + 1 < word.length() && word.charAt(i + 1) == quoteChar) {
                        i++;
                    } else {
                        quoteChar = 0;
                    }
                }
            } else if (ch == '\'' || ch == '"') {
                quoteChar = ch;
            } else if (ch == '{') {
                depth++;
            } else if (ch == '}') {
                if (depth > 0) {
                    depth--;
                }
            } else if (depth > 0 && ch == ':' && word.charAt(i + 1) == ':' && i + 2 < word.length() && word.charAt(i + 2) != '}'
                    && !word.startsWith("$$", i + 2) && !isUnquotedNameRunningIntoDollarQuote(word, i + 2)) {
                // WHY: "::" followed by a dollar-quoted constant ("{f::$$v$$}", masked "{f::$$0$$}") registered a marker named
                // after the masked placeholder ("$$0$$"). A name never starts with a dollar quote: leave it literal, as ":x$$v$$".
                // WHY: nor may an unquoted name run into one ("{f::v$$a$$}", masked "{f::v$$0$$}"): the marker was named
                // "v$$0$$" and the constant dropped from the CQL. As the top-level ":x$$v$$", such a "::name" stays literal
                // text (also as a glued value of a native or MyBatis key, so "#{k}::v$$a$$" is not a mixed-style native marker).
                return i;
            }
        }

        return -1;
    }

    /**
     * Returns {@code true} if the unquoted marker name starting at {@code nameStart} (ending as
     * {@link #namedParameterNameEnd(String, int)} ends it) contains a {@code $$}, the start of a dollar-quoted constant (a
     * complete one is masked as {@code $$n$$}). A quoted name ({@code "a$$b"}) is an identifier and ends at its closing quote.
     */
    private static boolean isUnquotedNameRunningIntoDollarQuote(final String word, final int nameStart) {
        if (word.charAt(nameStart) == '"') {
            return false;
        }

        final int dollarIndex = word.indexOf("$$", nameStart);

        return dollarIndex >= 0 && dollarIndex < namedParameterNameEnd(word, nameStart);
    }

    /** Reads split token spans without copying the token list or shifting its unconsumed suffix. */
    private static final class TokenReader {
        private final List<String> words;
        private int index;
        private String pendingWord;
        private int pendingStart;
        private boolean previousLiteralValueSeparator;
        private boolean lastLiteralValueSeparator;
        private boolean previousArithmeticOperator;
        private boolean lastArithmeticOperator;
        private boolean previousLiteralEntryStart;
        private boolean lastLiteralEntryStart;

        TokenReader(final List<String> words) {
            this.words = words;
        }

        boolean hasNext() {
            return pendingWord != null || index < words.size();
        }

        String next(final int[] literalState) {
            final String word = pendingWord == null ? words.get(index++) : pendingWord;
            final int start = pendingWord == null ? 0 : pendingStart;
            int splitIndex = -1;

            if (literalState[1] == 0 && !word.startsWith("/*", start)) {
                splitIndex = indexOfGluedLiteralIbatisParameter(word, start, literalState[0]);

                // A native marker glued to a literal's opening brace ("{:k:'v'}", "{:a") is split off as well, so the
                // native-marker branch sees it as a token of its own that starts a literal entry.
                final int entryMarkerIndex = indexOfGluedLiteralEntryMarker(word, start);

                if (entryMarkerIndex > start && (splitIndex <= start || entryMarkerIndex < splitIndex)) {
                    splitIndex = entryMarkerIndex;
                }
            }

            final String result;

            if (splitIndex > start) {
                result = word.substring(start, splitIndex);
                pendingWord = word;
                pendingStart = splitIndex;
            } else {
                result = start == 0 ? word : word.substring(start);
                pendingWord = null;
            }

            previousLiteralValueSeparator = lastLiteralValueSeparator;
            final boolean endsWithSeparator = result.endsWith(PREFIX_OF_NAMED_PARAMETER);

            // Only a trailing ':' matters to the native-marker branch. Most tokens cannot change
            // a false state, so avoid classifying every ordinary token as whitespace/comment text.
            if ((lastLiteralValueSeparator || endsWithSeparator) && !isCommentOrSpaceToken(result)) {
                lastLiteralValueSeparator = endsWithSeparator;
            }

            previousArithmeticOperator = lastArithmeticOperator;
            previousLiteralEntryStart = lastLiteralEntryStart;

            if (!isCommentOrSpaceToken(result)) {
                // Only an exact single-character operator token: SqlParser keeps "+=", "->", "||" etc. as tokens of their own.
                lastArithmeticOperator = result.length() == 1 && "+-*/%".indexOf(result.charAt(0)) >= 0;
                // A ',' token, or a token ending in a literal's opening '{' (not a MyBatis "#{"); the caller checks that the
                // innermost open container is a '{' literal.
                lastLiteralEntryStart = SK.COMMA.equals(result) || (result.endsWith("{") && !result.endsWith(LEFT_OF_IBATIS_NAMED_PARAMETER));
            }

            return result;
        }

        /**
         * Returns {@code true} if the previous non-blank, non-comment token is a {@code ,} or ends in an opening
         * <code>&#123;</code> that is not part of a MyBatis marker, so the current token starts an entry if the innermost
         * open container is a <code>&#123;...&#125;</code> literal.
         */
        boolean followsLiteralEntryStart() {
            return previousLiteralEntryStart;
        }

        /** Returns the first character of the next token without consuming it, or {@code 0} if there is none. */
        char peekFirstChar() {
            if (pendingWord != null) {
                return pendingWord.charAt(pendingStart);
            }

            return index < words.size() && !words.get(index).isEmpty() ? words.get(index).charAt(0) : 0;
        }

        boolean followsLiteralValueSeparator() {
            return previousLiteralValueSeparator;
        }

        /** Returns {@code true} if the previous non-blank, non-comment token is exactly one of {@code + - * / %}. */
        boolean followsArithmeticOperator() {
            return previousArithmeticOperator;
        }
    }

    /**
     * Finds a MyBatis marker glued to a literal's opening brace or map/UDT field separator ({@code {street:#{street}}}): returns
     * the index of the {@code '#'} that directly follows a literal <code>&#123;</code> or a {@code ':'} at brace depth &gt; 0, or -1. As in
     * {@link #indexOfEmbeddedLiteralNamedParameter(String, int)}, the depth is tracked within the token from
     * {@code startDepth}, and quoted literals are skipped. A token that itself starts with a marker is scanned too, so
     * the value of a marker key ({@code #{k}:#{v}}) is split off as well; for a key marker spanning several tokens, the
     * token holding its closing brace (<code>TEXT&#125;:#&#123;v&#125;</code>) is scanned from a depth that still
     * counts the marker's own <code>&#123;</code>, so the {@code ':'} after that brace is at the depth of the enclosing
     * literal.
     *
     * @param word the token containing the unconsumed span
     * @param fromIndex the inclusive start of the unconsumed span
     * @param startDepth the brace depth in effect before that span
     * @return the marker's index in {@code word}, or {@code -1} if no split is needed
     */
    private static int indexOfGluedLiteralIbatisParameter(final String word, final int fromIndex, final int startDepth) {
        if (word.indexOf(LEFT_OF_IBATIS_NAMED_PARAMETER, fromIndex + 1) < 0) {
            return -1;
        }

        char quoteChar = 0;
        int depth = startDepth;

        for (int i = fromIndex, len = word.length(); i < len; i++) {
            final char ch = word.charAt(i);

            if (quoteChar != 0) {
                if (ch == '\\') {
                    i++;
                } else if (ch == quoteChar) {
                    if (i + 1 < len && word.charAt(i + 1) == quoteChar) {
                        i++;
                    } else {
                        quoteChar = 0;
                    }
                }
            } else if (ch == '\'' || ch == '"') {
                quoteChar = ch;
            } else if (ch == '{') {
                depth++;
                // Split a marker key at the opening literal brace as well as a marker value after ':'.
                // The opening brace of a MyBatis property is not itself a literal boundary.
                if ((i == fromIndex || word.charAt(i - 1) != '#') && word.startsWith(LEFT_OF_IBATIS_NAMED_PARAMETER, i + 1)) {
                    return i + 1;
                }
            } else if (ch == '}') {
                if (depth > 0) {
                    depth--;
                }
            } else if (depth > 0 && ch == ':' && word.startsWith(LEFT_OF_IBATIS_NAMED_PARAMETER, i + 1)) {
                return i + 1;
            }
        }

        return -1;
    }

    /**
     * Finds a native {@code :name} marker glued to a literal's opening brace ({@code {:k:'v'}}, {@code {:a}): returns the
     * index of the {@code ':'} that directly follows a <code>&#123;</code> (outside quoted literals, and not the brace of a
     * MyBatis <code>#&#123;</code>) and is followed by the start of a name (see
     * {@link #isLiteralEntryMarkerNameStart(char)}), or -1.
     *
     * @param word the token containing the unconsumed span
     * @param fromIndex the inclusive start of the unconsumed span
     * @return the marker's index in {@code word}, or {@code -1} if no split is needed
     */
    private static int indexOfGluedLiteralEntryMarker(final String word, final int fromIndex) {
        if (word.indexOf("{:", fromIndex) < 0) {
            return -1;
        }

        char quoteChar = 0;

        for (int i = fromIndex, len = word.length(); i + 2 < len; i++) {
            final char ch = word.charAt(i);

            if (quoteChar != 0) {
                if (ch == '\\') {
                    i++;
                } else if (ch == quoteChar) {
                    if (i + 1 < len && word.charAt(i + 1) == quoteChar) {
                        i++;
                    } else {
                        quoteChar = 0;
                    }
                }
            } else if (ch == '\'' || ch == '"') {
                quoteChar = ch;
            } else if (ch == '{' && word.charAt(i + 1) == _PREFIX_OF_NAMED_PARAMETER && (i == 0 || word.charAt(i - 1) != '#')
                    && isLiteralEntryMarkerNameStart(word.charAt(i + 2))) {
                return i + 1;
            }
        }

        return -1;
    }

    /**
     * Returns {@code true} if {@code ch}, the character after the {@code ':'} of a marker that starts a
     * <code>&#123;...&#125;</code> literal entry, starts a name: a letter, {@code _} or the {@code "} of a quoted name. Anything
     * else ({@code {b: 3, :2}}, {@code {::x}}, a lone {@code ':'}) is left as literal text, as before.
     */
    private static boolean isLiteralEntryMarkerNameStart(final char ch) {
        return Character.isLetter(ch) || ch == '_' || ch == '"';
    }

    /**
     * Returns {@code true} if the next token starts with a masked backtick outside any dollar quote, that is, if a marker
     * name ending the current token is glued to a {@code `}. {@code bracketMask} is never {@code null} when the statement
     * contains a backtick.
     */
    private static boolean isFollowedByBacktick(final TokenReader tokens, final int[] literalState, final BracketMask bracketMask) {
        return bracketMask != null && literalState[1] == 0 && tokens.peekFirstChar() == bracketMask.backtick;
    }

    /**
     * Creates the exception for a native named marker glued to a backtick ({@code :`x`}, {@code :x`y`},
     * {@code {f::`x`}}): CQL has no backtick quoting, so the marker would otherwise get a wrong name.
     *
     * @param markerText the marker text before the backtick (possibly masked), for example {@code ":"} or {@code ":x"}
     */
    private static IllegalArgumentException backtickGluedNamedParameter(final String markerText, final BracketMask bracketMask) {
        return new IllegalArgumentException("Invalid named parameter: " + restoreParameterName(markerText, bracketMask)
                + "`...`. Backtick-quoted parameter names are not supported in CQL; write the name unquoted, for example :name.");
    }

    /**
     * Returns {@code true} if the marker name {@code word[nameStart, nameEnd)} is unquoted (does not start with {@code '}
     * or {@code "}) but contains a {@code '} or {@code "}: a string literal or quoted identifier glued to the marker, which
     * SqlParser leaves in the marker's token ({@code :x'a'}, {@code :x"a"}).
     */
    private static boolean isQuoteGluedNamedParameter(final String word, final int nameStart, final int nameEnd) {
        if (nameStart >= nameEnd) {
            return false;
        }

        final char first = word.charAt(nameStart);

        if (first == '\'' || first == '"') {
            return false;
        }

        for (int i = nameStart + 1; i < nameEnd; i++) {
            final char ch = word.charAt(i);

            if (ch == '\'' || ch == '"') {
                return true;
            }
        }

        return false;
    }

    /**
     * Creates the exception for a native named marker whose unquoted name runs into a glued string literal or quoted
     * identifier ({@code :x'a'}, {@code {f::x"a"}}).
     *
     * @param markerText the marker text including the glued quote (possibly masked), for example {@code ":x'a'"}
     */
    private static IllegalArgumentException quoteGluedNamedParameter(final String markerText, final BracketMask bracketMask) {
        return new IllegalArgumentException("Invalid named parameter: " + restoreParameterName(markerText, bracketMask)
                + ". An unquoted parameter name cannot contain ' or \"; a string literal or quoted identifier glued to a named parameter is not valid CQL.");
    }

    /**
     * Returns the end of the marker name that starts at {@code parameterNameStart} in {@code word}. SqlParser leaves the
     * braces that close enclosing literals attached to a marker (<code>:street&#125;</code> in
     * <code>&#123;street: :street&#125;</code>), and, when such a literal is itself a map key, the glued separator and value
     * after them (<code>:x&#125;:1&#125;</code> in <code>&#123;&#123;f: :x&#125;:1&#125;</code>). An unquoted name therefore
     * ends at its first closing brace; a quoted name ends its token, so only trailing braces are excluded from it.
     */
    private static int namedParameterNameEnd(final String word, final int parameterNameStart) {
        if (parameterNameStart < word.length() && word.charAt(parameterNameStart) != '"') {
            // WHY: a name cannot contain '}'. Stripping only trailing braces made ":x}:1}" the marker "x}:1" and dropped "}:1".
            final int braceIndex = word.indexOf('}', parameterNameStart);

            return braceIndex < 0 ? word.length() : braceIndex;
        }

        int end = word.length();

        while (end > parameterNameStart && word.charAt(end - 1) == '}') {
            end--;
        }

        return end;
    }

    /**
     * Returns the end of the name of a {@code :name} token that follows an arithmetic operator inside braces or starts an
     * entry of a <code>&#123;...&#125;</code> literal, where it may be a map key. An unquoted name ends before a glued map key/value separator ({@code k} in {@code :k:2}, and
     * in <code>:k&#125;:</code> for a key that closes a nested literal); without one, the name ends as in
     * {@link #namedParameterNameEnd(String, int)}. A quoted name
     * ({@code :"k"}) needs no check (SqlParser ends the token at its closing quote), and a {@code ':'} directly after
     * the prefix ({@code ::x}) stays part of the name, as outside braces.
     */
    private static int literalNamedParameterNameEnd(final String word) {
        final int separatorIndex = word.length() > 2 && word.charAt(1) != '"' ? word.indexOf(_PREFIX_OF_NAMED_PARAMETER, 2) : -1;

        if (separatorIndex < 0) {
            return namedParameterNameEnd(word, 1);
        }

        int end = separatorIndex;

        while (end > 1 && word.charAt(end - 1) == '}') {
            end--;
        }

        return end;
    }

    /**
     * Removes CQL {@code //} line comments before tokenization. SqlParser already removes {@code --} and block
     * comments, but treats the two slash characters as ordinary tokens, which otherwise hides a leading DML keyword.
     * Existing quoted literals, {@code --} comments, and block comments are copied verbatim so slash pairs inside
     * those regions are never mistaken for the start of a {@code //} comment.
     */
    private static String removeDoubleSlashComments(final String cql) {
        if (!cql.contains("//")) {
            return cql;
        }

        final StringBuilder result = new StringBuilder(cql.length());

        for (int i = 0, len = cql.length(); i < len; i++) {
            final char ch = cql.charAt(i);

            if (ch == '\'' || ch == '"') {
                final char quoteChar = ch;
                result.append(ch);

                for (i++; i < len; i++) {
                    final char quotedChar = cql.charAt(i);
                    result.append(quotedChar);

                    if (quotedChar == quoteChar) {
                        if (i + 1 < len && cql.charAt(i + 1) == quoteChar) {
                            result.append(cql.charAt(++i));
                        } else {
                            break;
                        }
                    }
                }
            } else if (ch == '$' && i + 1 < len && cql.charAt(i + 1) == '$') {
                final int closingIndex = cql.indexOf("$$", i + 2);
                final int end = closingIndex < 0 ? len : closingIndex + 2;
                result.append(cql, i, end);
                i = end - 1;
            } else if (ch == '-' && i + 1 < len && cql.charAt(i + 1) == '-') {
                final int start = i;
                i += 2;

                while (i < len && cql.charAt(i) != '\r' && cql.charAt(i) != '\n') {
                    i++;
                }

                result.append(cql, start, i);

                if (i < len) {
                    result.append(cql.charAt(i));
                }
            } else if (ch == '/' && i + 1 < len && cql.charAt(i + 1) == '*') {
                final int closingIndex = cql.indexOf("*/", i + 2);
                final int end = closingIndex < 0 ? len : closingIndex + 2;
                result.append(cql, i, end);
                i = end - 1;
            } else if (ch == '/' && i + 1 < len && cql.charAt(i + 1) == '/') {
                i += 2;

                while (i < len && cql.charAt(i) != '\r' && cql.charAt(i) != '\n') {
                    i++;
                }

                if (i < len) {
                    result.append(cql.charAt(i));
                }
            } else {
                result.append(ch);
            }
        }

        return result.toString();
    }

    /**
     * Replaces every complete dollar-quoted string constant ({@code $$...$$}) with a numeric placeholder
     * ({@code $$0$$}, {@code $$1$$}, ...) and appends the original constants, in order, to
     * {@code dollarQuotedStrings}. The placeholders contain no separator, quote or comment characters, so
     * SqlParser keeps each one as a single token that {@link #updateLiteralState(int[], StringBuilder, String, BracketMask)}
     * still recognizes as dollar quoted. Backslashes in ordinary quoted literals/identifiers are doubled temporarily
     * because SqlParser recognizes backslash escaping while CQL does not. If {@code bracketMask} is not {@code null},
     * every {@code [} / {@code ]} outside quoted regions, dollar-quoted constants and comments is replaced by its
     * left / right character, every {@code #} there that does not open a MyBatis <code>#&#123;</code> marker by its
     * hash character, and every {@code `} there by its backtick character (CQL has no backtick quoting, while SqlParser
     * would read everything up to the next {@code `}, or to the end, as one MySQL quoted identifier and hide the markers
     * in it). A {@code $$} inside an ordinary quoted region or comment is left untouched, and an unterminated
     * {@code $$} is left as-is.
     * {@code //} comments must already have been removed (see {@link #removeDoubleSlashComments(String)}).
     */
    private static String maskCqlStrings(final String cql, final List<String> dollarQuotedStrings, final BracketMask bracketMask) {
        final boolean maskBrackets = bracketMask != null;

        if (!maskBrackets && !cql.contains("$$") && cql.indexOf('\\') < 0) {
            return cql;
        }

        final StringBuilder result = new StringBuilder(cql.length());

        for (int i = 0, len = cql.length(); i < len; i++) {
            final char ch = cql.charAt(i);

            if (ch == '\'' || ch == '"') {
                final char quoteChar = ch;
                result.append(ch);

                for (i++; i < len; i++) {
                    final char quotedChar = cql.charAt(i);
                    result.append(quotedChar);

                    if (quotedChar == '\\') {
                        result.append('\\');
                    } else if (quotedChar == quoteChar) {
                        if (i + 1 < len && cql.charAt(i + 1) == quoteChar) {
                            result.append(cql.charAt(++i));
                        } else {
                            break;
                        }
                    }
                }
            } else if (ch == '$' && i + 1 < len && cql.charAt(i + 1) == '$') {
                final int closingIndex = cql.indexOf("$$", i + 2);

                if (closingIndex < 0) {
                    result.append(cql, i, len);
                    break;
                }

                result.append("$$").append(dollarQuotedStrings.size()).append("$$");
                dollarQuotedStrings.add(cql.substring(i, closingIndex + 2));
                i = closingIndex + 1;
            } else if (ch == '-' && i + 1 < len && cql.charAt(i + 1) == '-') {
                final int start = i;

                while (i < len && cql.charAt(i) != '\r' && cql.charAt(i) != '\n') {
                    i++;
                }

                result.append(cql, start, i);

                if (i < len) {
                    result.append(cql.charAt(i));
                }
            } else if (ch == '/' && i + 1 < len && cql.charAt(i + 1) == '*') {
                final int closingIndex = cql.indexOf("*/", i + 2);
                final int end = closingIndex < 0 ? len : closingIndex + 2;
                result.append(cql, i, end);
                i = end - 1;
            } else if (maskBrackets && ch == '[') {
                result.append(bracketMask.left);
            } else if (maskBrackets && ch == ']') {
                result.append(bracketMask.right);
            } else if (maskBrackets && ch == '#' && (i + 1 >= len || cql.charAt(i + 1) != '{')) {
                result.append(bracketMask.hash); // not a CQL comment: keep it out of SqlParser's MySQL hash-comment handling
            } else if (maskBrackets && ch == '`') {
                result.append(bracketMask.backtick); // CQL has no backtick quotes: keep it out of SqlParser's MySQL identifier quoting
            } else {
                result.append(ch);
            }
        }

        return result.toString();
    }

    /**
     * Appends a token to {@code result}, reversing {@link #maskCqlStrings(String, List, BracketMask)}: restores
     * dollar-quoted constants, masked brackets, masked {@code #} and masked {@code `}, and removes the extra backslash from every encoded pair
     * inside an ordinary quoted region.
     * Placeholder-like text inside an ordinary quoted region, and comment tokens (retained only in "-- Keep comments"
     * mode), are left untouched.
     */
    private static void appendRestoredCqlStrings(final StringBuilder result, final String word, final List<String> dollarQuotedStrings,
            final BracketMask bracketMask) {
        final boolean maskBrackets = bracketMask != null;

        if (isCommentOrSpaceToken(word) || (word.indexOf("$$") < 0 && word.indexOf('\\') < 0 && !(maskBrackets && (word.indexOf(bracketMask.left) >= 0
                || word.indexOf(bracketMask.right) >= 0 || word.indexOf(bracketMask.hash) >= 0 || word.indexOf(bracketMask.backtick) >= 0)))) {
            result.append(word);
            return;
        }

        char quoteChar = 0;

        for (int i = 0, len = word.length(); i < len; i++) {
            final char ch = word.charAt(i);

            if (quoteChar != 0) {
                result.append(ch);

                if (ch == '\\' && i + 1 < len && word.charAt(i + 1) == '\\') {
                    i++;
                } else if (ch == quoteChar) {
                    if (i + 1 < len && word.charAt(i + 1) == quoteChar) {
                        result.append(word.charAt(++i));
                    } else {
                        quoteChar = 0;
                    }
                }
            } else if (ch == '\'' || ch == '"') {
                quoteChar = ch;
                result.append(ch);
            } else if (ch == '$' && i + 1 < len && word.charAt(i + 1) == '$') {
                int digitEnd = i + 2;

                // At most 9 digits, so Integer.parseInt cannot overflow.
                while (digitEnd < len && digitEnd - i < 11 && word.charAt(digitEnd) >= '0' && word.charAt(digitEnd) <= '9') {
                    digitEnd++;
                }

                final int index = digitEnd > i + 2 && digitEnd + 1 < len && word.charAt(digitEnd) == '$' && word.charAt(digitEnd + 1) == '$'
                        ? Integer.parseInt(word, i + 2, digitEnd, 10)
                        : -1;

                if (index >= 0 && index < dollarQuotedStrings.size()) {
                    result.append(dollarQuotedStrings.get(index));
                    i = digitEnd + 1;
                } else {
                    result.append(ch);
                }
            } else if (maskBrackets && ch == bracketMask.left) {
                result.append('[');
            } else if (maskBrackets && ch == bracketMask.right) {
                result.append(']');
            } else if (maskBrackets && ch == bracketMask.hash) {
                result.append('#');
            } else if (maskBrackets && ch == bracketMask.backtick) {
                result.append('`');
            } else {
                result.append(ch);
            }
        }
    }

    /**
     * Restores masked characters and doubled backslashes inside quoted literals/identifiers on an extracted parameter name
     * (reversing {@link #maskCqlStrings(String, List, BracketMask)} on text that will not pass through {@code appendRestoredCqlStrings}).
     */
    private static String restoreParameterName(final String text, final BracketMask bracketMask) {
        final String unmasked = unmaskBrackets(text, bracketMask);

        if (unmasked.indexOf('\\') < 0) {
            return unmasked;
        }

        final StringBuilder sb = new StringBuilder(unmasked.length());
        char quoteChar = 0;

        for (int i = 0, len = unmasked.length(); i < len; i++) {
            final char ch = unmasked.charAt(i);
            sb.append(ch);

            if (quoteChar != 0) {
                if (ch == '\\' && i + 1 < len && unmasked.charAt(i + 1) == '\\') {
                    i++;
                } else if (ch == quoteChar) {
                    if (i + 1 < len && unmasked.charAt(i + 1) == quoteChar) {
                        sb.append(unmasked.charAt(++i));
                    } else {
                        quoteChar = 0;
                    }
                }
            } else if (ch == '\'' || ch == '"') {
                quoteChar = ch;
            }
        }

        return sb.length() == unmasked.length() ? unmasked : sb.toString();
    }

    /**
     * Replaces the masked bracket, hash and backtick characters in {@code text} with {@code [} / {@code ]} / {@code #} / {@code `};
     * returns it as-is if {@code bracketMask} is {@code null}.
     */
    private static String unmaskBrackets(final String text, final BracketMask bracketMask) {
        return bracketMask == null ? text
                : text.replace(bracketMask.left, '[').replace(bracketMask.right, ']').replace(bracketMask.hash, '#').replace(bracketMask.backtick, '`');
    }

    /**
     * Returns {@code true} if {@code cql} contains a {@code #} that does not open a MyBatis marker (anywhere, literals and
     * comments included; {@link #maskCqlStrings(String, List, BracketMask)} masks only those outside them).
     */
    private static boolean hasBareHash(final String cql) {
        for (int i = cql.indexOf('#'); i >= 0; i = cql.indexOf('#', i + 1)) {
            if (i + 1 >= cql.length() || cql.charAt(i + 1) != '{') {
                return true;
            }
        }

        return false;
    }

    /**
     * Four unused non-ASCII characters standing in for {@code [}, {@code ]}, a bare {@code #} (one that does not
     * open a MyBatis marker), and {@code `} during tokenization, plus the tokenizer that treats them as single-character
     * separators. Private-use characters are preferred.
     */
    private static final class BracketMask {
        final char left;
        final char right;
        final char hash;
        final char backtick;
        final SqlParser.Tokenizer tokenizer;

        BracketMask(final char left, final char right, final char hash, final char backtick) {
            this.left = left;
            this.right = right;
            this.hash = hash;
            this.backtick = backtick;
            // The default separators also include PostgreSQL JSON operators that start with '?' ("?-", "?|", "?&",
            // "?#", "?-|", "?||"). CQL has none of them, and keeping them would glue a bind marker to the next
            // character, so that "a = ?-1" yields the token "?-" and the marker is not counted.
            // CQL's slice operator ".." (for example "m[:from..:to]") is added as a separator: '.' and ':' are not
            // separators, so ":from..:to" would otherwise be ONE token, read as a single marker named "from..:to".
            this.tokenizer = SqlParser.tokenizer(
                    CQL_TOKENIZER.tokenizerConfig().toBuilder().withSeparator(left).withSeparator(right).withSeparator(hash).withSeparator(backtick).build());
        }

        /**
         * Returns the cached default mask, or, if the statement already contains one of its characters (anywhere,
         * including literals and comments), a mask built from the first four usable characters the statement does not
         * contain, so that a real character is never mistaken for a masked one on restore. Private-use characters
         * are tried first, then any other non-ASCII BMP character that SqlParser gives no meaning of its own (not a
         * surrogate, whitespace or identifier character). Returns {@code null} if fewer than four usable characters
         * are absent from the statement.
         */
        static BracketMask of(final String cql) {
            if (cql.indexOf(DEFAULT_MASKED_LEFT_BRACKET) < 0 && cql.indexOf(DEFAULT_MASKED_RIGHT_BRACKET) < 0 && cql.indexOf(DEFAULT_MASKED_HASH) < 0
                    && cql.indexOf(DEFAULT_MASKED_BACKTICK) < 0) {
                return DEFAULT_BRACKET_MASK;
            }

            final char[] maskChars = new char[4];
            int found = 0;

            // Probe a small private-use window via indexOf before allocating an 8 KB BMP BitSet.
            for (int ch = DEFAULT_MASKED_LEFT_BRACKET; ch <= FAST_PROBE_PRIVATE_USE_LIMIT && found < maskChars.length; ch++) {
                if (cql.indexOf((char) ch) < 0) {
                    maskChars[found++] = (char) ch;
                }
            }

            if (found == maskChars.length) {
                return new BracketMask(maskChars[0], maskChars[1], maskChars[2], maskChars[3]);
            }

            final BitSet used = new BitSet(Character.MAX_VALUE + 1);

            for (int i = 0, len = cql.length(); i < len; i++) {
                used.set(cql.charAt(i));
            }

            for (int ch = FAST_PROBE_PRIVATE_USE_LIMIT + 1; ch <= LAST_PRIVATE_USE_CHAR && found < maskChars.length; ch++) {
                if (!used.get(ch)) {
                    maskChars[found++] = (char) ch;
                }
            }

            for (int ch = 0x80; ch <= Character.MAX_VALUE && found < maskChars.length; ch++) {
                if ((ch < DEFAULT_MASKED_LEFT_BRACKET || ch > LAST_PRIVATE_USE_CHAR) && !used.get(ch) && isUsableMaskChar((char) ch)) {
                    maskChars[found++] = (char) ch;
                }
            }

            return found < maskChars.length ? null : new BracketMask(maskChars[0], maskChars[1], maskChars[2], maskChars[3]);
        }

        // A mask character must stay a lone separator token: SqlParser joins identifier characters into words (and
        // e.g. only accepts '?' as a marker when no identifier character follows it) and skips whitespace.
        private static boolean isUsableMaskChar(final char ch) {
            return !Character.isSurrogate(ch) && !Character.isWhitespace(ch) && !Character.isSpaceChar(ch) && !Character.isUnicodeIdentifierPart(ch);
        }
    }

    /**
     * Rules out DML for ordinary leading words such as CREATE/ALTER without tokenizing the body.
     * Possible DML initials and unusual prefixes are left to the full tokenizer. This deliberately
     * avoids scanning/comparing the keyword twice on the common DML path.
     */
    private static boolean hasNonOperationPrefix(final String cql) {
        int start = 0;
        final int len = cql.length();

        while (start < len) {
            final char ch = cql.charAt(start);

            if (ch >= 'A' && ch <= 'Z' || ch >= 'a' && ch <= 'z') {
                // Initials of SELECT, INSERT, UPDATE, DELETE, MERGE and BEGIN. Returning false only means "not ruled
                // out": the statement is then tokenized and classified by isOpSqlPrefix, which also rejects other
                // keywords that start with one of these letters (for example DROP and USE).
                return switch (ch) {
                    case 'S', 's', 'I', 'i', 'U', 'u', 'D', 'd', 'M', 'm', 'B', 'b' -> false;
                    default -> true;
                };
            } else if (Character.isWhitespace(ch)) {
                start++;
            } else if (cql.startsWith("--", start) || cql.startsWith("//", start)) {
                start += 2;

                while (start < len && cql.charAt(start) != '\r' && cql.charAt(start) != '\n') {
                    start++;
                }
            } else if (cql.startsWith("/*", start)) {
                final int end = cql.indexOf("*/", start + 2);

                if (end < 0) {
                    return true;
                }

                start = end + 2;
            } else {
                return false;
            }
        }

        return true;
    }

    /**
     * Returns {@code true} if the first non-comment, non-whitespace token of the parsed statement is one of the
     * recognized data-operation keywords ({@code SELECT}, {@code INSERT}, {@code UPDATE}, {@code DELETE},
     * {@code MERGE}, or {@code BEGIN} for a Cassandra batch). Only such statements have their parameter
     * placeholders detected and normalized. Other statements (DDL such as
     * {@code CREATE}/{@code ALTER}/{@code DROP}) still receive statement-level normalization,
     * but their contents are not scanned for placeholders.
     */
    private static boolean isOpSqlPrefix(final List<String> words) {
        for (final String word : words) {
            if (!isCommentOrSpaceToken(word)) {
                return isOpSqlPrefixWord(word);
            }
        }

        return false;
    }

    /**
     * Equivalent to {@code opSqlPrefixSet.contains(word.toUpperCase())} but without allocating a temporary
     * upper-cased String. All entries of {@code opSqlPrefixSet} are uppercase ASCII keywords, so a
     * case-insensitive scan yields the identical result.
     */
    private static boolean isOpSqlPrefixWord(final String word) {
        for (final String prefix : opSqlPrefixSet) {
            if (prefix.equalsIgnoreCase(word)) {
                return true;
            }
        }

        return false;
    }

    /** Returns {@code true} if the token is blank or starts a comment ({@code --}, {@code //}, or a block comment). */
    private static boolean isCommentOrSpaceToken(final String word) {
        return Strings.isBlank(word) || word.startsWith("--") || word.startsWith("//") || word.startsWith("/*");
    }

    /**
     * Extracts the parameter name from the inside of an iBatis/MyBatis {@code #{...}} marker. Leading and trailing
     * whitespace is removed and, mirroring MyBatis, anything after the first comma (e.g. {@code #{id,jdbcType=INT}})
     * is dropped so only the property name remains. Returns {@link Strings#EMPTY} when the content is empty or blank.
     */
    private static String extractIbatisNamedParameter(final String content) {
        final String trimmed = Strings.stripToEmpty(content);

        if (Strings.isEmpty(trimmed)) {
            return Strings.EMPTY;
        }

        final int commaIndex = trimmed.indexOf(SK._COMMA);
        return (commaIndex >= 0 ? trimmed.substring(0, commaIndex) : trimmed).trim();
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
     * <p>Inputs of at most {@value #MAX_CACHEABLE_CQL_LENGTH} UTF-16 code units are eligible for the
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
     *         named placeholder, a native named placeholder that is backtick-quoted or whose name runs into a backtick
     *         ({@code :`x`}, {@code :x`y`}, {@code {f::`x`}}) or, unquoted, into a string literal or quoted identifier
     *         ({@code :x'a'}, {@code :x"a"}), mixed parameter styles (markers between backticks count,
     *         since a backtick is ordinary text in CQL), or a MyBatis placeholder missing its closing brace;
     *         or if brackets, backticks, or a {@code #} that does not open a MyBatis marker require masking but fewer
     *         than four unused mask characters are available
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
     * inside a shutdown hook, so any failure leaves the cache absent and every parse runs uncached instead (the
     * shutdown-time behavior that {@link #parse(String)} documents; abacus-query's {@code ParsedSql} has the same helper but
     * creates its own cache directly).
     *
     * @param factory creates the pool
     * @return the new pool, or {@code null} if {@code factory} threw
     */
    static KeyedObjectPool<String, PoolableAdapter<ParsedCql>> createCache(final Supplier<KeyedObjectPool<String, PoolableAdapter<ParsedCql>>> factory) {
        try {
            return factory.get();
        } catch (final Throwable e) { // NOSONAR - the cache is optional; no failure to build it may break class initialization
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
     * <li>For recognized data operations, comments are removed and each run of whitespace outside quoted
     *     literals, quoted identifiers, and dollar-quoted ({@code $$...$$}) string constants is collapsed to a single space; the
     *     contents of these quoted regions are kept verbatim (a statement that starts
     *     with the line {@code -- Keep comments} keeps its block comments, verbatim and unscanned)</li>
     * <li>Leading and trailing whitespace is stripped</li>
     * <li>All trailing semicolons (and any whitespace between or around them) are removed</li>
     * </ul>
     * <p>Inside CQL string literals and quoted identifiers, doubled quotes escape the quote character;
     * backslashes are ordinary characters and are preserved without escaping the following quote.</p>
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
     * Likewise, a native named marker whose unquoted name runs into a string literal or quoted identifier glued to it
     * ({@code :x'a'}, {@code :x"a"}, {@code {f: :x'a'}}, {@code {f::x'a'}}) is rejected with an
     * {@link IllegalArgumentException} instead of taking the literal into its name; a quoted name such as {@code :"x"} is
     * not affected.</p>
     * <p>Statements whose first keyword is not a recognized data operation are not scanned for
     * placeholders; only surrounding whitespace and trailing semicolons are removed.</p>
     *
     * <p>Markers inside list literals and subscripts are handled like any other marker: for example
     * {@code l + [:a, :b]}, {@code m[:k] = :v}, the slice {@code m[:from..:to]} and {@code l + [#{a}]} become
     * {@code l + [?, ?]}, {@code m[?] = ?}, {@code m[?..?]} and {@code l + [?]}, respectively. Every
     * {@code ?} inside {@code [...]} is included in {@link #parameterCount()}.</p>
     *
     * <p>MyBatis markers inside braces are recognized after the opening brace, a field separator, whitespace, or
     * {@code ,}, including {@code {street:#{street}}} and {@code {#{k,jdbcType=VARCHAR}:#{v}}}. Markers in quoted text
     * remain unchanged, and mixing MyBatis and native parameter styles is rejected even without separating whitespace.</p>
     * <p>MyBatis property names are trimmed, and attributes after the first comma are ignored: for example,
     * {@code #{ userId, jdbcType=BIGINT }} contributes the name {@code userId} to {@link #namedParameters()}.</p>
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
     * <p><b>Known limitation.</b> A native marker that follows a type hint in a field or map value, such as
     * <code>&#123;f: (int) :x&#125;</code>, is <i>not</i> rewritten and is <i>not</i> counted: it cannot be told apart from
     * a tuple map key followed by its separator, as in <code>&#123;(1, 2) :3&#125;</code>. Such a statement reaches the
     * driver with the native marker still in it and will not bind correctly. Writing the statement with positional
     * {@code ?} markers avoids this parser limitation.</p>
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
        return hashCode;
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
            return N.equals(cql, other.cql);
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
