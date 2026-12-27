/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.da.TestBase;

public class ParsedCqlMarkerScannerTest extends TestBase {

    // ---- List literals, subscripts & slice ranges ([...]) ----

    @Test
    public void positionalMarkersInsideListLiteralsAndSubscriptsAreCounted() {
        assertEquals(3, ParsedCql.parse("UPDATE t SET l = l + [?, ?] WHERE id = ?").parameterCount());
        assertEquals(3, ParsedCql.parse("UPDATE t SET l[?] = ? WHERE id = ?").parameterCount());
        assertEquals(3, ParsedCql.parse("INSERT INTO t (id, l) VALUES (?, [?, ?])").parameterCount());
        assertEquals(4, ParsedCql.parse("UPDATE t SET l = [[?, ?], [?]] WHERE id = ?").parameterCount());
        assertEquals(3, ParsedCql.parse("UPDATE t SET m = {'k': [?, ?]} WHERE id = ?").parameterCount());

        final ParsedCql parsed = ParsedCql.parse("SELECT * FROM t WHERE m[?]>=? AND l[?]<>? ALLOW FILTERING");
        assertEquals(4, parsed.parameterCount());
        assertEquals("SELECT * FROM t WHERE m[?]>=? AND l[?]<>? ALLOW FILTERING", parsed.parameterizedCql());
        assertTrue(parsed.namedParameters().isEmpty());

        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET l = [?] WHERE id = :id"));
    }

    @Test
    public void namedAndMyBatisMarkersInsideBracketsAreRewritten() {
        assertParsed("UPDATE t SET l = l + [:x, :y] WHERE id = :id", "UPDATE t SET l = l + [?, ?] WHERE id = ?", "x", "y", "id");
        assertParsed("UPDATE t SET m[:k] = :v WHERE id = :id", "UPDATE t SET m[?] = ? WHERE id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = {'k': [:a, :b]} WHERE id = :id", "UPDATE t SET m = {'k': [?, ?]} WHERE id = ?", "a", "b", "id");
        assertParsed("UPDATE t SET l = [#{a}, #{b}] WHERE id = #{id}", "UPDATE t SET l = [?, ?] WHERE id = ?", "a", "b", "id");
    }

    @Test
    public void namedMarkersAroundSliceRangeAreSeparateMarkers() {
        assertParsed("SELECT m[:from..:to] FROM t WHERE id = :id", "SELECT m[?..?] FROM t WHERE id = ?", "from", "to", "id");
        assertParsed("SELECT m[..:to] FROM t WHERE id = :id", "SELECT m[..?] FROM t WHERE id = ?", "to", "id");
        assertParsed("SELECT m[:from..] FROM t WHERE id = :id", "SELECT m[?..] FROM t WHERE id = ?", "from", "id");
        assertEquals("SELECT s[1..3] FROM t WHERE a = '..:x' AND id = ?",
                ParsedCql.parse("SELECT s[1..3] FROM t WHERE a = '..:x' AND id = ?").parameterizedCql());
    }

    @Test
    public void bracketsInsideQuotesAndCommentsAreIgnored() {
        assertParsed("SELECT \"col[1]\" FROM t WHERE a = 'x[y' AND b = :b", "SELECT \"col[1]\" FROM t WHERE a = 'x[y' AND b = ?", "b");

        final ParsedCql commented = ParsedCql.parse("UPDATE t SET l = [? /* ? ] */, ?] WHERE id = ? -- [?]");
        assertEquals("UPDATE t SET l = [? , ?] WHERE id = ?", commented.parameterizedCql());
        assertEquals(3, commented.parameterCount());

        final ParsedCql closingBracketInString = ParsedCql.parse("UPDATE t SET l = ['a?', ?, 'b]'] WHERE id = ?");
        assertEquals(2, closingBracketInString.parameterCount());
        assertEquals("UPDATE t SET l = ['a?', ?, 'b]'] WHERE id = ?", closingBracketInString.parameterizedCql());
    }

    @Test
    public void bracketsWorkWithPrivateUseAndAllNonAsciiCharactersInCommentsOrLiterals() {
        for (final char ch : new char[] { '\uE000', '\uE001' }) {
            final ParsedCql lineComment = ParsedCql.parse("UPDATE t SET l = [:a] WHERE id = :id -- " + ch);
            assertEquals("UPDATE t SET l = [?] WHERE id = ?", lineComment.parameterizedCql());
            assertEquals(2, lineComment.parameterCount());

            final ParsedCql blockComment = ParsedCql.parse("UPDATE t SET l = l + [?, ?] /* " + ch + " */ WHERE id = ?");
            assertEquals(3, blockComment.parameterCount());
            assertEquals("UPDATE t SET l = l + [?, ?] WHERE id = ?", blockComment.parameterizedCql());

            final ParsedCql literal = ParsedCql.parse("UPDATE t SET l = [:a] WHERE id = :id AND n = 'x" + ch + "y'");
            assertEquals("UPDATE t SET l = [?] WHERE id = ? AND n = 'x" + ch + "y'", literal.parameterizedCql());
            assertEquals(2, literal.parameterCount());
            assertEquals("a", literal.namedParameters().get(0));
            assertEquals("id", literal.namedParameters().get(1));
        }

        final StringBuilder privateUse = new StringBuilder();
        for (char ch = '\uE000'; ch <= '\uF8FF'; ch++) {
            privateUse.append(ch);
        }
        assertParsed("UPDATE t SET l = [:a] WHERE id = :id /* " + privateUse + " */", "UPDATE t SET l = [?] WHERE id = ?", "a", "id");
        final ParsedCql literalAllPrivateUse = ParsedCql.parse("UPDATE t SET l = [?, ?] WHERE id = ? AND n = '" + privateUse + "'");
        assertEquals("UPDATE t SET l = [?, ?] WHERE id = ? AND n = '" + privateUse + "'", literalAllPrivateUse.parameterizedCql());
        assertEquals(3, literalAllPrivateUse.parameterCount());

        final StringBuilder allNonAscii = new StringBuilder();
        for (int ch = 0x80; ch <= Character.MAX_VALUE; ch++) {
            if (!Character.isSurrogate((char) ch)) {
                allNonAscii.append((char) ch);
            }
        }
        final String comment = " /* " + allNonAscii + " */";
        assertParsed("UPDATE t SET l = [:a] WHERE id = :id" + comment, "UPDATE t SET l = [?] WHERE id = ?", "a", "id");
        assertParsed("UPDATE t SET l = :a WHERE id = :id" + comment, "UPDATE t SET l = ? WHERE id = ?", "a", "id");
    }

    // ---- Value keywords & compact boundaries ----

    @Test
    public void compactNativeMarkersAfterCqlKeywordsStayInBindOrder() {
        final ParsedCql query = ParsedCql.parse("SELECT:answer FROM t WHERE id in:ids AND attrs CONTAINS KEY:key LIMIT:count");
        assertEquals("SELECT? FROM t WHERE id in? AND attrs CONTAINS KEY? LIMIT?", query.parameterizedCql());
        assertEquals(Map.of(0, "answer", 1, "ids", 2, "key", 3, "count"), query.namedParameters());

        final ParsedCql update = ParsedCql.parse("UPDATE t USING TIMESTAMP:instant AND TTL:ttl SET note=:note WHERE id=:id");
        assertEquals("UPDATE t USING TIMESTAMP? AND TTL? SET note=? WHERE id=?", update.parameterizedCql());
        assertEquals(Map.of(0, "instant", 1, "ttl", 2, "note", 3, "id"), update.namedParameters());
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE id IN:ids AND kind=?"));
    }

    @Test
    public void compactMyBatisMarkersFollowWholeKeywordsButDoNotRewriteLiteralKeys() {
        final ParsedCql query = ParsedCql.parse("SELECT * FROM t WHERE id IN#{ids} LIMIT#{count}");
        assertEquals("SELECT * FROM t WHERE id IN? LIMIT?", query.parameterizedCql());
        assertEquals(Map.of(0, "ids", 1, "count"), query.namedParameters());

        final ParsedCql literal = ParsedCql.parse("UPDATE t SET thing={ttl:5,key:'x',timestamp:7} WHERE id=:id");
        assertEquals("UPDATE t SET thing={ttl:5,key:'x',timestamp:7} WHERE id=?", literal.parameterizedCql());
        assertEquals(Map.of(0, "id"), literal.namedParameters());
        assertEquals(0, ParsedCql.parse("SELECT myLimit:value FROM t").parameterCount());
    }

    @Test
    public void markersCanImmediatelyFollowBetweenAndAnd() {
        assertParsed("SELECT * FROM t WHERE k BETWEEN :a AND:b", "SELECT * FROM t WHERE k BETWEEN ? AND?", "a", "b");
        assertParsed("SELECT * FROM t WHERE k BETWEEN:a and:b", "SELECT * FROM t WHERE k BETWEEN? and?", "a", "b");
        assertParsed("SELECT * FROM t WHERE k BETWEEN#{a} AND#{b}", "SELECT * FROM t WHERE k BETWEEN? AND?", "a", "b");
        assertParsed("SELECT * FROM t WHERE k BETWEEN 'a'AND:b", "SELECT * FROM t WHERE k BETWEEN 'a'AND?", "b");
        assertParsed("SELECT * FROM t WHERE k BETWEEN $$a$$AND:b", "SELECT * FROM t WHERE k BETWEEN $$a$$AND?", "b");
        assertParsed("SELECT * FROM t WHERE k BETWEEN 'a'AND#{b}", "SELECT * FROM t WHERE k BETWEEN 'a'AND?", "b");
        assertParsed("SELECT * FROM t WHERE k BETWEEN :a AND/* AND:x */:b", "SELECT * FROM t WHERE k BETWEEN ? AND ?", "a", "b");

        assertEquals(0, ParsedCql.parse("SELECT * FROM t WHERE k = ' AND:b' AND c = $$ AND:c $$").parameterCount());
        assertEquals(0, ParsedCql.parse("SELECT x$and:b FROM t").parameterCount());
        assertEquals(0, ParsedCql.parse("SELECT brand:x FROM t").parameterCount());
        assertEquals(0, ParsedCql.parse("UPDATE t SET u = {and:5} WHERE k = 1").parameterCount());
    }

    @Test
    public void dataOperationBoundariesAndWordStartsCoverQuotesDollarsAndColons() {
        assertEquals(0, ParsedCql.parse("SELECT").parameterCount());
        assertEquals(0, ParsedCql.parse("SELECT\"col\" FROM t").parameterCount());
        assertEquals(0, ParsedCql.parse("SELECT'lit' FROM t").parameterCount());
        assertEquals(0, ParsedCql.parse("SELECT$$lit$$ FROM t").parameterCount());
        assertEquals(1, ParsedCql.parse("SELECT:x FROM t").parameterCount());
        // Non-SELECT keyword immediately followed by ':' is not treated as a data operation.
        assertEquals(0, ParsedCql.parse("INSERT:x").parameterCount());
        assertEquals(0, ParsedCql.parse("SELECTx FROM t WHERE a = :x").parameterCount());

        // markerBoundary branches: after single quote, double quote, single dot, colon outside map value
        assertParsed("SELECT 'a':x FROM t", "SELECT 'a'? FROM t", "x");
        assertParsed("SELECT \"a\":x FROM t", "SELECT \"a\"? FROM t", "x");
        assertEquals(0, ParsedCql.parse("SELECT a.:x FROM t").parameterCount());
        assertParsed("SELECT * FROM t WHERE a = :x AND b = 'c'", "SELECT * FROM t WHERE a = ? AND b = 'c'", "x");
        assertEquals(1, ParsedCql.parse("SELECT a::text FROM t WHERE id = :id").parameterCount());

        // startsWord branches: double quote, single dollar vs double dollar before value keyword
        assertParsed("SELECT * FROM t WHERE k BETWEEN \"a\"AND:b", "SELECT * FROM t WHERE k BETWEEN \"a\"AND?", "b");
        assertEquals(0, ParsedCql.parse("SELECT * FROM t WHERE k = $AND:b").parameterCount());

        // entryStart branches: underscore, double-quote, letter, and non-identifier digit; map value ":: " vs "::}"
        assertParsed("UPDATE t SET m = {:_k: 1} WHERE id = 1", "UPDATE t SET m = {?: 1} WHERE id = 1", "_k");
        assertParsed("UPDATE t SET m = {a:: } WHERE id = :id", "UPDATE t SET m = {a:: } WHERE id = ?", "id");
        assertParsed("UPDATE t SET m = {a::} WHERE id = :id", "UPDATE t SET m = {a::} WHERE id = ?", "id");
    }

    // ---- Native markers in map/UDT/set literals ({...}), tuples & operators ----

    @Test
    public void mapAndUdtLiteralColonsAreNotMisinterpretedAsMarkers() {
        final ParsedCql spaced = ParsedCql.parse("UPDATE t SET m = {'a': 'b'} WHERE id = ?");
        assertEquals(1, spaced.parameterCount());
        assertEquals("UPDATE t SET m = {'a': 'b'} WHERE id = ?", spaced.parameterizedCql());

        final ParsedCql quotedNoParam = ParsedCql.parse("UPDATE t SET m = {'k': 'v'} WHERE id = 1");
        assertEquals("UPDATE t SET m = {'k': 'v'} WHERE id = 1", quotedNoParam.parameterizedCql());
        assertEquals("UPDATE t SET m = {'k': 'v'} WHERE id = 1", quotedNoParam.originalCql());
        assertEquals(0, quotedNoParam.parameterCount());
        assertTrue(quotedNoParam.namedParameters().isEmpty());

        final ParsedCql unspacedNoParam = ParsedCql.parse("UPDATE t SET m = {'a':1,'b':2} WHERE id = 5");
        assertEquals(0, unspacedNoParam.parameterCount());
        assertTrue(unspacedNoParam.namedParameters().isEmpty());
        assertEquals("UPDATE t SET m = {'a':1,'b':2} WHERE id = 5", unspacedNoParam.parameterizedCql());

        final ParsedCql unspacedWithParam = ParsedCql.parse("UPDATE t SET m = {'a':1,'b':2} WHERE id = ?");
        assertEquals(1, unspacedWithParam.parameterCount());
        assertTrue(unspacedWithParam.namedParameters().isEmpty());
        assertEquals("UPDATE t SET m = {'a':1,'b':2} WHERE id = ?", unspacedWithParam.parameterizedCql());

        assertParsed("UPDATE t SET m = {'a':1} WHERE id = :userId", "UPDATE t SET m = {'a':1} WHERE id = ?", "userId");
        assertParsed("UPDATE t SET m = {'a::b':1} WHERE id = :id", "UPDATE t SET m = {'a::b':1} WHERE id = ?", "id");
        assertParsed("SELECT a::text FROM t WHERE id = :id", "SELECT a::text FROM t WHERE id = ?", "id");
    }

    @Test
    public void bracesInsideStringLiteralsDoNotAffectContainerDepth() {
        final ParsedCql openBrace = ParsedCql.parse("UPDATE t SET note = 'a{b' WHERE id = :id");
        assertEquals(1, openBrace.parameterCount());
        assertEquals("id", openBrace.namedParameters().get(0));
        assertEquals("UPDATE t SET note = 'a{b' WHERE id = ?", openBrace.parameterizedCql());

        final ParsedCql jsonFragment = ParsedCql.parse("UPDATE t SET data = '{\"k\":1' WHERE id = :id");
        assertEquals(1, jsonFragment.parameterCount());
        assertEquals("id", jsonFragment.namedParameters().get(0));
        assertEquals("UPDATE t SET data = '{\"k\":1' WHERE id = ?", jsonFragment.parameterizedCql());

        final ParsedCql closeBraceInMap = ParsedCql.parse("UPDATE t SET m = {'k':'a}b','n':5} WHERE id = ?");
        assertEquals(1, closeBraceInMap.parameterCount());
        assertTrue(closeBraceInMap.namedParameters().isEmpty());
        assertEquals("UPDATE t SET m = {'k':'a}b','n':5} WHERE id = ?", closeBraceInMap.parameterizedCql());

        for (final String literal : List.of("'a''{:fake}b'", "\"a\"\"{:fake}b\"", "'a\\''{:fake}b'")) {
            assertParsed("UPDATE t SET v=" + literal + ", tags={:real} WHERE k=:k", "UPDATE t SET v=" + literal + ", tags={?} WHERE k=?", "real", "k");
        }
    }

    @Test
    public void nativeMarkersInUdtAndMapValuesAreRewritten() {
        assertParsed("UPDATE t SET address = {street: :street, zip: :zip} WHERE id = :id", "UPDATE t SET address = {street: ?, zip: ?} WHERE id = ?", "street",
                "zip", "id");
        assertParsed("UPDATE t SET address={street::street,zip::zip} WHERE id=:id", "UPDATE t SET address={street:?,zip:?} WHERE id=?", "street", "zip", "id");
        assertParsed("UPDATE t SET u = {street::street, city::city} WHERE id = :id", "UPDATE t SET u = {street:?, city:?} WHERE id = ?", "street", "city",
                "id");
        assertParsed("UPDATE t SET u = {street::street} WHERE id = :id", "UPDATE t SET u = {street:?} WHERE id = ?", "street", "id");
        assertParsed("UPDATE t SET u = {a:{b::inner}} WHERE id = :id", "UPDATE t SET u = {a:{b:?}} WHERE id = ?", "inner", "id");
        assertParsed("UPDATE t SET l = [{street::street}] WHERE id = :id", "UPDATE t SET l = [{street:?}] WHERE id = ?", "street", "id");
        assertParsed("UPDATE t SET m = {'a''b'::v} WHERE id = :id", "UPDATE t SET m = {'a''b':?} WHERE id = ?", "v", "id");
        assertParsed("UPDATE t SET m = {a::} WHERE id = :id", "UPDATE t SET m = {a::} WHERE id = ?", "id");
        assertParsed("UPDATE t SET m = {-:k::} WHERE id = :id", "UPDATE t SET m = {-?::} WHERE id = ?", "k", "id");
    }

    @Test
    public void nativeMarkerStartingBraceLiteralEntryIsRecognizedAsParameter() {
        assertParsed("UPDATE t SET m = {:k:'v'} WHERE id = :id", "UPDATE t SET m = {?:'v'} WHERE id = ?", "k", "id");
        assertParsed("UPDATE t SET m = {'a':'b', :k:'v'} WHERE id = 1", "UPDATE t SET m = {'a':'b', ?:'v'} WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = {:k: 'v'} WHERE id = 1", "UPDATE t SET m = {?: 'v'} WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = { :k : 'v' } WHERE id = 1", "UPDATE t SET m = { ? : 'v' } WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = {:k: :v} WHERE id = 1", "UPDATE t SET m = {?: ?} WHERE id = 1", "k", "v");
        assertParsed("UPDATE t SET m = {:k::v} WHERE id = 1", "UPDATE t SET m = {?:?} WHERE id = 1", "k", "v");
        assertParsed("UPDATE t SET m = m + {:k:1,:k2:2} WHERE id = 1", "UPDATE t SET m = m + {?:1,?:2} WHERE id = 1", "k", "k2");
        assertParsed("UPDATE t SET m = {'a': 1, :k: 2} WHERE id = 1", "UPDATE t SET m = {'a': 1, ?: 2} WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = {:k:$$v$$} WHERE id = 1", "UPDATE t SET m = {?:$$v$$} WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = {:\"K\": 'v'} WHERE id = 1", "UPDATE t SET m = {?: 'v'} WHERE id = 1", "\"K\"");
        assertParsed("UPDATE t SET m = {:k: {f: :x}} WHERE id = 1", "UPDATE t SET m = {?: {f: ?}} WHERE id = 1", "k", "x");
        assertParsed("UPDATE t SET tags = tags + {:tag} WHERE id = :id", "UPDATE t SET tags = tags + {?} WHERE id = ?", "tag", "id");
        assertParsed("UPDATE t SET s = {:a, :b} WHERE id = 1", "UPDATE t SET s = {?, ?} WHERE id = 1", "a", "b");
        assertParsed("INSERT INTO t (id, m) VALUES (:id, {:k::v})", "INSERT INTO t (id, m) VALUES (?, {?:?})", "id", "k", "v");
        assertParsed("SELECT * FROM t WHERE m = {:k: 'v'} ALLOW FILTERING", "SELECT * FROM t WHERE m = {?: 'v'} ALLOW FILTERING", "k");

        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET m = {:k'a': 1} WHERE id = 1")).getMessage()
                .startsWith("Invalid named parameter: :k'a'. "));
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET m = {:k: #{v}} WHERE id = 1"));
    }

    @Test
    public void colonTokensThatDoNotStartALiteralEntryAreUnaffected() {
        assertParsed("UPDATE t SET u = {f::x, g::y} WHERE id = 1", "UPDATE t SET u = {f:?, g:?} WHERE id = 1", "x", "y");
        assertParsed("UPDATE t SET u = {f: :x} WHERE id = 1", "UPDATE t SET u = {f: ?} WHERE id = 1", "x");
        assertParsed("UPDATE t SET u = {f:1} WHERE id = 1", "UPDATE t SET u = {f:1} WHERE id = 1");
        assertParsed("UPDATE t SET m = {1 :2} WHERE id = 1", "UPDATE t SET m = {1 :2} WHERE id = 1");
        assertParsed("UPDATE t SET m = {b: 3, :2} WHERE id = :id", "UPDATE t SET m = {b: 3, :2} WHERE id = ?", "id");
        assertParsed("UPDATE t SET m = {#{k}: 'v'} WHERE id = #{id}", "UPDATE t SET m = {?: 'v'} WHERE id = ?", "k", "id");
        assertParsed("UPDATE t SET m = {'{:k}': 'v'} WHERE id = :id", "UPDATE t SET m = {'{:k}': 'v'} WHERE id = ?", "id");
        assertParsed("UPDATE t SET m = {-:k: 1} WHERE id = 1", "UPDATE t SET m = {-?: 1} WHERE id = 1", "k");
        assertParsed("UPDATE t SET u = {loc: (:lat, :lon)} WHERE id = 1", "UPDATE t SET u = {loc: (?, ?)} WHERE id = 1", "lat", "lon");
    }

    @Test
    public void nativeMarkerInsideParenthesesWithinBracesIsRewritten() {
        assertAll(parsed("UPDATE t SET u = {loc: (:lat, :lon)} WHERE id = :id", "UPDATE t SET u = {loc: (?, ?)} WHERE id = ?", "lat", "lon", "id"),
                parsed("UPDATE t SET u = {loc:(:lat,:lon)} WHERE id = :id", "UPDATE t SET u = {loc:(?,?)} WHERE id = ?", "lat", "lon", "id"),
                parsed("UPDATE t SET u = {ts: fn(:x)} WHERE id = :id", "UPDATE t SET u = {ts: fn(?)} WHERE id = ?", "x", "id"),
                parsed("UPDATE t SET u = {a: f(:x), b: :y} WHERE id = :id", "UPDATE t SET u = {a: f(?), b: ?} WHERE id = ?", "x", "y", "id"),
                parsed("UPDATE t SET u = {a:f(:x),b::y} WHERE id = :id", "UPDATE t SET u = {a:f(?),b:?} WHERE id = ?", "x", "y", "id"),
                () -> assertEquals(ParsedCql.parse("UPDATE t SET u = {a: f(#{x}), b: #{y}} WHERE id = #{id}").parameterizedCql(),
                        ParsedCql.parse("UPDATE t SET u = {a: f(:x), b: :y} WHERE id = :id").parameterizedCql()),
                parsed("UPDATE t SET u = {a: ((:x)), b: :y} WHERE id = :id", "UPDATE t SET u = {a: ((?)), b: ?} WHERE id = ?", "x", "y", "id"),
                parsed("INSERT INTO t (id, u) VALUES (:id, {loc: (:lat, :lon)})", "INSERT INTO t (id, u) VALUES (?, {loc: (?, ?)})", "id", "lat", "lon"),
                () -> assertEquals(ParsedCql.parse("UPDATE t SET u = {loc: (#{lat}, #{lon})} WHERE id = #{id}").parameterCount(),
                        ParsedCql.parse("UPDATE t SET u = {loc: (:lat, :lon)} WHERE id = :id").parameterCount()),
                parsed("UPDATE t SET m = {'k':(1),'j':2} WHERE id = :id", "UPDATE t SET m = {'k':(1),'j':2} WHERE id = ?", "id"),
                parsed("UPDATE t SET u = {(1,2):'x'} WHERE id = :id", "UPDATE t SET u = {(1,2):'x'} WHERE id = ?", "id"),
                parsed("UPDATE t SET u = {a: '(' , b: :y} WHERE id = :id", "UPDATE t SET u = {a: '(' , b: ?} WHERE id = ?", "y", "id"),
                parsed("UPDATE t SET u = {a: (1, {b::x})} WHERE id = :id", "UPDATE t SET u = {a: (1, {b:?})} WHERE id = ?", "x", "id"),
                parsed("UPDATE t SET tags = tags + {:tag} WHERE id = :id", "UPDATE t SET tags = tags + {?} WHERE id = ?", "tag", "id"));
    }

    @Test
    public void nativeMarkerAfterTypeHintInsideBracesIsBoundInOrder() {
        assertAll(parsed("UPDATE t SET u = {f: (int) :x} WHERE k = :k", "UPDATE t SET u = {f: (int) ?} WHERE k = ?", "x", "k"),
                parsed("UPDATE t SET u={f:(int):x, g:{k:(text) :y}} WHERE k=:k", "UPDATE t SET u={f:(int)?, g:{k:(text) ?}} WHERE k=?", "x", "y", "k"),
                parsed("UPDATE t SET m = {(1, 2) :3, (4, 5):(int) :x} WHERE k = :k", "UPDATE t SET m = {(1, 2) :3, (4, 5):(int) ?} WHERE k = ?", "x", "k"),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {f: (int) :x} WHERE k = ?")),
                parsed("UPDATE t SET u = {f: 1 + #{x}} WHERE k = #{k}", "UPDATE t SET u = {f: 1 + ?} WHERE k = ?", "x", "k"),
                parsed("UPDATE t SET u = {f: (int) #{x}} WHERE k = #{k}", "UPDATE t SET u = {f: (int) ?} WHERE k = ?", "x", "k"),
                () -> assertEquals(2, ParsedCql.parse("UPDATE t SET u = {f: (int) ?} WHERE k = ?").parameterCount()));
    }

    @Test
    public void nativeMarkerAfterArithmeticOperatorInsideBracesIsRewritten() {
        assertAll(parsed("UPDATE t SET u = {f: 1 + :x} WHERE k = :k", "UPDATE t SET u = {f: 1 + ?} WHERE k = ?", "x", "k"),
                parsed("UPDATE t SET m = {'a': -:x} WHERE k = :k", "UPDATE t SET m = {'a': -?} WHERE k = ?", "x", "k"),
                parsed("UPDATE t SET u = {f: :x - :y} WHERE k = :k", "UPDATE t SET u = {f: ? - ?} WHERE k = ?", "x", "y", "k"),
                parsed("UPDATE t SET u = {f: 2 * :x, g: :y / :z, h: 7 % :w} WHERE k = :k", "UPDATE t SET u = {f: 2 * ?, g: ? / ?, h: 7 % ?} WHERE k = ?", "x",
                        "y", "z", "w", "k"),
                parsed("UPDATE t SET u = {f:2*:x,g:1-:y} WHERE k = :k", "UPDATE t SET u = {f:2*?,g:1-?} WHERE k = ?", "x", "y", "k"),
                parsed("INSERT INTO t (k, m) VALUES (:k, {1: 1 + :v})", "INSERT INTO t (k, m) VALUES (?, {1: 1 + ?})", "k", "v"),
                parsed("UPDATE t SET u = {f: 1 + /* c */ :x} WHERE k = :k", "UPDATE t SET u = {f: 1 + ?} WHERE k = ?", "x", "k"),
                () -> assertEquals(ParsedCql.parse("UPDATE t SET u = {f: 1 + ?, g: -?} WHERE k = ?").parameterizedCql(),
                        ParsedCql.parse("UPDATE t SET u = {f: 1 + :x, g: -:y} WHERE k = :k").parameterizedCql()),
                () -> assertEquals(ParsedCql.parse("UPDATE t SET u = {f: 1 + #{x}, g: -#{y}} WHERE k = #{k}").parameterizedCql(),
                        ParsedCql.parse("UPDATE t SET u = {f: 1 + :x, g: -:y} WHERE k = :k").parameterizedCql()),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {f: 1 + :} WHERE k = :k")),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {f: 1 + :x} WHERE k = ?")),
                parsed("UPDATE t SET m = {'a': -1, '+': :v} WHERE k = :k", "UPDATE t SET m = {'a': -1, '+': ?} WHERE k = ?", "v", "k"),
                parsed("UPDATE t SET u = {f: 1 + (int) :x} WHERE k = :k", "UPDATE t SET u = {f: 1 + (int) ?} WHERE k = ?", "x", "k"));
    }

    @Test
    public void nativeMapKeyMarkerAfterArithmeticOperatorKeepsGluedSeparator() {
        assertAll(parsed("UPDATE t SET m = {-:k: 1} WHERE id = :id", "UPDATE t SET m = {-?: 1} WHERE id = ?", "k", "id"),
                parsed("UPDATE t SET m = {1 + :k: 'v'} WHERE id = :id", "UPDATE t SET m = {1 + ?: 'v'} WHERE id = ?", "k", "id"),
                parsed("UPDATE t SET m = {1 * :k:2, 3: 4} WHERE id = :id", "UPDATE t SET m = {1 * ?:2, 3: 4} WHERE id = ?", "k", "id"),
                parsed("UPDATE t SET m = {-:k: :v} WHERE id = :id", "UPDATE t SET m = {-?: ?} WHERE id = ?", "k", "v", "id"),
                parsed("UPDATE t SET m = {-:k:-:v} WHERE id = :id", "UPDATE t SET m = {-?:-?} WHERE id = ?", "k", "v", "id"),
                parsed("UPDATE t SET m = {-:k::v, 2 % :j::w} WHERE id = :id", "UPDATE t SET m = {-?:?, 2 % ?:?} WHERE id = ?", "k", "v", "j", "w", "id"),
                parsed("UPDATE t SET m = {-:k:{-:j:1}} WHERE id = :id", "UPDATE t SET m = {-?:{-?:1}} WHERE id = ?", "k", "j", "id"),
                parsed("UPDATE t SET m = {{-:k}: 1} WHERE id = :id", "UPDATE t SET m = {{-?}: 1} WHERE id = ?", "k", "id"),
                () -> assertEquals(ParsedCql.parse("UPDATE t SET m = {-?: 1, 1 + ?:?} WHERE id = ?").parameterizedCql(),
                        ParsedCql.parse("UPDATE t SET m = {-:k: 1, 1 + :j::v} WHERE id = :id").parameterizedCql()),
                () -> assertEquals(ParsedCql.parse("UPDATE t SET m = {-#{k}: 1, 1 + #{j}:#{v}} WHERE id = #{id}").parameterizedCql(),
                        ParsedCql.parse("UPDATE t SET m = {-:k: 1, 1 + :j::v} WHERE id = :id").parameterizedCql()),
                parsed("UPDATE t SET m = {-:\"K\": 1} WHERE id = :id", "UPDATE t SET m = {-?: 1} WHERE id = ?", "\"K\"", "id"),
                parsed("UPDATE t SET m = {-:k : 1} WHERE id = :id", "UPDATE t SET m = {-? : 1} WHERE id = ?", "k", "id"),
                parsed("UPDATE t SET u = {f: :x, g::y} WHERE id = :id", "UPDATE t SET u = {f: ?, g:?} WHERE id = ?", "x", "y", "id"),
                parsed("UPDATE t SET c = c - :x WHERE id = :id", "UPDATE t SET c = c - ? WHERE id = ?", "x", "id"));
    }

    @Test
    public void nativeMarkerEndingNestedLiteralMapKeyStopsAtClosingBrace() {
        assertAll(parsed("UPDATE t SET m = {{street: :s}: 1} WHERE k = :k", "UPDATE t SET m = {{street: ?}: 1} WHERE k = ?", "s", "k"),
                parsed("UPDATE t SET m = {{street: :s}:1} WHERE k = :k", "UPDATE t SET m = {{street: ?}:1} WHERE k = ?", "s", "k"),
                parsed("UPDATE t SET m = {{street::s}:1} WHERE k = :k", "UPDATE t SET m = {{street:?}:1} WHERE k = ?", "s", "k"),
                parsed("UPDATE t SET m = {{a: {b: :x}}:1} WHERE k = :k", "UPDATE t SET m = {{a: {b: ?}}:1} WHERE k = ?", "x", "k"),
                parsed("UPDATE t SET m = {{street: :s}:'v'} WHERE k = :k", "UPDATE t SET m = {{street: ?}:'v'} WHERE k = ?", "s", "k"));
    }

    @Test
    public void nestedLiteralMapKeyGluedToNamedValueRewritesBothMarkers() {
        assertAll(parsed("UPDATE t SET m = {{street::s}::v} WHERE k = :k", "UPDATE t SET m = {{street:?}:?} WHERE k = ?", "s", "v", "k"),
                parsed("UPDATE t SET m = {{street: :s}::v} WHERE k = :k", "UPDATE t SET m = {{street: ?}:?} WHERE k = ?", "s", "v", "k"),
                parsed("UPDATE t SET m = {{a::x}::y, {a::z}::w} WHERE k = :k", "UPDATE t SET m = {{a:?}:?, {a:?}:?} WHERE k = ?", "x", "y", "z", "w", "k"));
    }

    @Test
    public void unchangedNativeMarkerNameEndsAndQuotedBackslashesInBraces() {
        assertAll(parsed("UPDATE t SET m = {{street: :\"S\"}:1} WHERE k = :k", "UPDATE t SET m = {{street: ?}:1} WHERE k = ?", "\"S\"", "k"),
                parsed("UPDATE t SET a = {street: :s}, b = {c: {d::e}} WHERE k = :k", "UPDATE t SET a = {street: ?}, b = {c: {d:?}} WHERE k = ?", "s", "e",
                        "k"),
                parsed("UPDATE t SET m = {'a::b'::x} WHERE id = :id", "UPDATE t SET m = {'a::b':?} WHERE id = ?", "x", "id"),
                parsed("UPDATE t SET m = {(1, 2)::x} WHERE id = :id", "UPDATE t SET m = {(1, 2):?} WHERE id = ?", "x", "id"),
                parsed("SELECT * FROM t WHERE k = :k AND c IN (:a, :b)", "SELECT * FROM t WHERE k = ? AND c IN (?, ?)", "k", "a", "b"),
                parsed("UPDATE t SET u = {f::\"a\\b\"} WHERE id = 1", "UPDATE t SET u = {f:?} WHERE id = 1", "\"a\\b\""),
                parsed("UPDATE t SET u = {-:\"a\\b\": 1} WHERE id = 1", "UPDATE t SET u = {-?: 1} WHERE id = 1", "\"a\\b\""),
                parsed("UPDATE t SET u = {f: :\"a\\b\"} WHERE id = 1", "UPDATE t SET u = {f: ?} WHERE id = 1", "\"a\\b\""),
                parsed("UPDATE t SET u = {f::\"a\\\\b\", g::x} WHERE id = 1", "UPDATE t SET u = {f:?, g:?} WHERE id = 1", "\"a\\\\b\"", "x"));
    }

    @Test
    public void dollarQuotedMapKeysAndValuesWithNativeMarkers() {
        assertAll(parsed("UPDATE t SET m = {$$k$$::v} WHERE id = :id", "UPDATE t SET m = {$$k$$:?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = { $$k$$::v } WHERE id = :id", "UPDATE t SET m = { $$k$$:? } WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = {outer:{$$k$$::v}} WHERE id = :id", "UPDATE t SET m = {outer:{$$k$$:?}} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = {$$a::b$$::v} WHERE id = :id", "UPDATE t SET m = {$$a::b$$:?} WHERE id = ?", "v", "id"),
                parsed("SELECT * FROM t WHERE x = :x AND y = $$ {a::b}", "SELECT * FROM t WHERE x = ? AND y = $$ {a::b}", "x"),
                parsed("UPDATE t SET m = {{f: :x}:$$v$$} WHERE k = :k", "UPDATE t SET m = {{f: ?}:$$v$$} WHERE k = ?", "x", "k"),
                parsed("UPDATE t SET m = {-:k:$$v$$} WHERE k = :kk", "UPDATE t SET m = {-?:$$v$$} WHERE k = ?", "k", "kk"),
                parsed("UPDATE t SET m = {1 * :k:$$v w$$} WHERE k = :kk", "UPDATE t SET m = {1 * ?:$$v w$$} WHERE k = ?", "k", "kk"),
                parsed("UPDATE t SET m = {{f: :x}:$$a$$, {f: :y}:$$b:c$$} WHERE k = :k", "UPDATE t SET m = {{f: ?}:$$a$$, {f: ?}:$$b:c$$} WHERE k = ?", "x",
                        "y", "k"),
                parsed("UPDATE t SET m = {{a: {b: :x}}:$$v$$} WHERE k = :k", "UPDATE t SET m = {{a: {b: ?}}:$$v$$} WHERE k = ?", "x", "k"),
                parsed("UPDATE t SET m = {{f::x}:$$v$$} WHERE k = :k", "UPDATE t SET m = {{f:?}:$$v$$} WHERE k = ?", "x", "k"),
                parsed("SELECT * FROM t WHERE k = :k AND v = $$ :x $$", "SELECT * FROM t WHERE k = ? AND v = $$ :x $$", "k"),
                parsed("SELECT * FROM t WHERE k = :k AND v = $$:x$$", "SELECT * FROM t WHERE k = ? AND v = $$:x$$", "k"),
                parsed("UPDATE t SET m = {{f: :x}:$$:y$$} WHERE k = :k", "UPDATE t SET m = {{f: ?}:$$:y$$} WHERE k = ?", "x", "k"),
                parsed("UPDATE t SET m = {-:k:$$a :y}:$$} WHERE k = :kk", "UPDATE t SET m = {-?:$$a :y}:$$} WHERE k = ?", "k", "kk"),
                parsed("UPDATE t SET m = {{f: :x}:'$$v'} WHERE k = :k", "UPDATE t SET m = {{f: ?}:'$$v'} WHERE k = ?", "x", "k"),
                parsed("SELECT * FROM t WHERE a = 'p$$q' AND k = :k", "SELECT * FROM t WHERE a = 'p$$q' AND k = ?", "k"),
                parsed("SELECT * FROM t WHERE k = :k AND v = $$abc {{f: :x}:1}", "SELECT * FROM t WHERE k = ? AND v = $$abc {{f: :x}:1}", "k"),
                parsed("UPDATE t SET m = {{f: :x}:$$a::b WHERE k = :k", "UPDATE t SET m = {{f: ?}:$$a::b WHERE k = :k", "x"),
                parsed("UPDATE t SET m = {-:k:$$a::b c::d", "UPDATE t SET m = {-?:$$a::b c::d", "k"),
                parsed("UPDATE t SET m = {1 * :k:$$a::b}", "UPDATE t SET m = {1 * ?:$$a::b}", "k"),
                parsed("UPDATE t SET m = {{f: :x}:$$a::b$$, {f: :y}::v} WHERE k = :k", "UPDATE t SET m = {{f: ?}:$$a::b$$, {f: ?}:?} WHERE k = ?", "x", "y",
                        "v", "k"),
                parsed("UPDATE t SET m = {-:k::v}, n = $$a::b$$ WHERE k = :kk", "UPDATE t SET m = {-?:?}, n = $$a::b$$ WHERE k = ?", "k", "v", "kk"),
                parsed("UPDATE t SET m = {f::v, g: $$w$$} WHERE k = :k", "UPDATE t SET m = {f:?, g: $$w$$} WHERE k = ?", "v", "k"),
                parsed("UPDATE t SET m = {f::\"a$$b\"} WHERE k = :k", "UPDATE t SET m = {f:?} WHERE k = ?", "\"a$$b\"", "k"));
    }

    @Test
    public void validCqlMarkersInEveryValuePosition() {
        assertParsed("UPDATE t USING TTL :ttl AND TIMESTAMP :ts SET v = :v WHERE k = :k IF v = :old",
                "UPDATE t USING TTL ? AND TIMESTAMP ? SET v = ? WHERE k = ? IF v = ?", "ttl", "ts", "v", "k", "old");
        assertParsed("UPDATE t SET u = {a: :a, b: {c: :c}}, d = {(1, 2): :v} WHERE k = :k", "UPDATE t SET u = {a: ?, b: {c: ?}}, d = {(1, 2): ?} WHERE k = ?",
                "a", "c", "v", "k");
        assertParsed("SELECT * FROM t WHERE c = 'a''b:c' AND ts > '2020-01-01 10:00:00' AND n = $$it's :n$$ AND d = :d",
                "SELECT * FROM t WHERE c = 'a''b:c' AND ts > '2020-01-01 10:00:00' AND n = $$it's :n$$ AND d = ?", "d");
        assertParsed("SELECT a AS \"x:y\" FROM \"T\" WHERE \"Col\" = :\"Col\" AND k = :ü", "SELECT a AS \"x:y\" FROM \"T\" WHERE \"Col\" = ? AND k = ?",
                "\"Col\"", "ü");
        assertParsed("SELECT * FROM t ORDER BY v ANN OF :vec LIMIT 3", "SELECT * FROM t ORDER BY v ANN OF ? LIMIT 3", "vec");
        assertParsed("SELECT * FROM t WHERE a=:a--x\nAND b=:b/*c*/AND (x, y) > (:x, :y);;", "SELECT * FROM t WHERE a=? AND b=? AND (x, y) > (?, ?)", "a", "b",
                "x", "y");
    }

    // ---- Native marker rejection cases (unclosed quotes, glued quotes/dollar-quotes/backticks) ----

    @ParameterizedTest
    @ValueSource(strings = { "DELETE FROM t WHERE tenant=:\"tenant AND key=:key", "DELETE FROM t WHERE tenant=:'tenant AND key=:key",
            "UPDATE t SET age=42 WHERE tenant=:\"te\"\"nant IF version=1", "UPDATE t SET address={city::\"city} WHERE id=:id" })
    public void unterminatedQuotedNativeMarkerIsRejected(final String query) {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(query));
        assertTrue(ex.getMessage().contains("unclosed quoted parameter name"), ex::getMessage);
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT * FROM t WHERE a = :x'a' AND b = :y", "SELECT * FROM t WHERE a = :x\"a\"", "SELECT * FROM t WHERE a IN :x'a'",
            "SELECT * FROM t WHERE (a, b) = (:x'1', :y)", "UPDATE t SET u = {f: :x'a'} WHERE id = 1", "UPDATE t SET u = {f::x'a'} WHERE id = 1",
            "UPDATE t SET u = {-:k'a': 1} WHERE id = 1", "UPDATE t SET l = l + [:x\"q\"] WHERE id = 1", "UPDATE t SET u = {f::x\"a\"} WHERE id = 1",
            "UPDATE t SET u = {-:k::v'a'} WHERE id = 1", "SELECT * FROM t WHERE m[:x'a'] = 1", "SELECT * FROM t WHERE a = ::x'a'",
            "SELECT * FROM t WHERE a = :x'a''b'", "UPDATE t SET u = {f: 1 + :x'a'} WHERE id = 1", "INSERT INTO t (a) VALUES (:x'a')" })
    public void nativeMarkerNameGluedToQuoteIsRejected(final String cql) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql), cql);
        assertTrue(e.getMessage().contains("An unquoted parameter name cannot contain ' or \""), cql + " -> " + e.getMessage());
    }

    @Test
    public void quoteGluedMarkerMessageShowsMarkerAndQuotedNamesRemainValid() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :x'a' AND b = :y")).getMessage()
                .startsWith("Invalid named parameter: :x'a'. "));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {f::x\"a\"} WHERE id = 1")).getMessage()
                .startsWith("Invalid named parameter: :x\"a\". "));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {-:k'a': 1} WHERE id = 1")).getMessage()
                .startsWith("Invalid named parameter: :k'a'. "));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET l = l + [:x'a'] WHERE id = 1")).getMessage()
                .startsWith("Invalid named parameter: :x'a'. "));

        assertParsed("SELECT * FROM t WHERE a = :\"x\\y\" AND b = :'m\\n'", "SELECT * FROM t WHERE a = ? AND b = ?", "\"x\\y\"", "'m\\n'");
        assertParsed("SELECT * FROM t WHERE a = :x AND b = 'it''s'", "SELECT * FROM t WHERE a = ? AND b = 'it''s'", "x");
        assertParsed("UPDATE t SET u = {f::\"a\"} WHERE id = 1", "UPDATE t SET u = {f:?} WHERE id = 1", "\"a\"");
        assertParsed("UPDATE t SET u = {-:k:'a'} WHERE id = 1", "UPDATE t SET u = {-?:'a'} WHERE id = 1", "k");
        assertParsed("UPDATE t SET m = m + {{f: :x}:'v'} WHERE id = 1", "UPDATE t SET m = m + {{f: ?}:'v'} WHERE id = 1", "x");
        assertParsed("SELECT * FROM t WHERE a = #{map['k']}", "SELECT * FROM t WHERE a = ?", "map['k']");
        assertParsed("SELECT * FROM t WHERE a = 'x:y' AND b = :b", "SELECT * FROM t WHERE a = 'x:y' AND b = ?", "b");
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT * FROM t WHERE k = :k AND v = :x$$v$$", "UPDATE t SET m = {f::$$v$$} WHERE k = :k",
            "UPDATE t SET m = {{f: :x}::$$v$$} WHERE k = :k", "UPDATE t SET m = {-:k::$$v$$} WHERE k = :kk", "UPDATE t SET m = {f::yf$$a$$} WHERE k = :k",
            "UPDATE t SET m = {f::yf$$a$$ } WHERE k = :k", "UPDATE t SET m = {{f: :x}::yf$$a$$} WHERE k = :k", "UPDATE t SET m = {-:k::v$$a$$} WHERE k = :kk",
            "UPDATE t SET m = {{a::y$$q$$}::w} WHERE k = :k", "UPDATE t SET m = {#{k}::v$$a$$} WHERE id = #{id}" })
    public void nativeMarkerGluedToDollarQuoteIsRejected(final String cql) {
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql), cql);
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT * FROM t WHERE a = :`x`", "SELECT * FROM t WHERE a = :`x` AND b = 1", "UPDATE t SET m = m + {1 + :`x`} WHERE id = 1",
            "UPDATE t SET u = {f::`x`} WHERE id = 1", "UPDATE t SET u = {a: 1, f::`x`} WHERE id = 1", "UPDATE t SET u = {f::`x`, g: :g} WHERE id = :id",
            "INSERT INTO t (id, u) VALUES (1, {f::`x`})", "UPDATE t SET u = {f: :`x`} WHERE id = 1", "SELECT * FROM t WHERE a = :x`y`",
            "SELECT * FROM t WHERE a = ::`x`", "SELECT * FROM t WHERE a = :x::`y`", "UPDATE t SET u = {f: 1 + ::`x`} WHERE id = 1",
            "UPDATE t SET u = {f::x`y`} WHERE id = 1", "UPDATE t SET u = {-:k::x`y`} WHERE id = 1", "UPDATE t SET u = {-:k`x`: 1} WHERE id = 1",
            "UPDATE t SET u = {{f: :x}::y`z`} WHERE id = 1", "SELECT * FROM t WHERE a = :\"a\"`y`", "SELECT * FROM t WHERE m[:x`y`] = 1",
            "SELECT * FROM t WHERE (a) = (:x`y`)", "UPDATE t SET l = l + [:x`y`] WHERE id = 1", "UPDATE t SET u = {f: -:x`y`} WHERE id = 1",
            "SELECT * FROM t WHERE a = :a AND b = `:x`", "SELECT * FROM t WHERE a = :x`" })
    public void nativeMarkerNameGluedToBacktickIsRejected(final String cql) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql));
        assertTrue(e.getMessage().contains("Backtick-quoted parameter names are not supported"), cql + " -> " + e.getMessage());
    }

    @Test
    public void backtickGluedMarkerMessagesAndOrdinaryBackticks() {
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :x`y`")).getMessage()
                .startsWith("Invalid named parameter: :x`...`."));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {f::x`y`} WHERE id = 1")).getMessage()
                .startsWith("Invalid named parameter: :x`...`."));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :`x`")).getMessage()
                .startsWith("Invalid named parameter: :`...`."));

        final IllegalArgumentException bareColon = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :"));
        assertTrue(bareColon.getMessage().contains("Parameter name cannot be empty"), bareColon.getMessage());
        assertFalse(bareColon.getMessage().contains("Backtick"), bareColon.getMessage());

        assertParsed("SELECT `a FROM t WHERE b = :b", "SELECT `a FROM t WHERE b = ?", "b");
        assertParsed("SELECT * FROM t WHERE a = '`' AND b = :b", "SELECT * FROM t WHERE a = '`' AND b = ?", "b");
        assertParsed("UPDATE t SET u = {f: '::`x`'} WHERE id = :id", "UPDATE t SET u = {f: '::`x`'} WHERE id = ?", "id");
        assertParsed("SELECT * FROM t WHERE a = :x `y`", "SELECT * FROM t WHERE a = ? `y`", "x");
        assertParsed("UPDATE t SET u = {f: :x}`y` WHERE id = 1", "UPDATE t SET u = {f: ?}`y` WHERE id = 1", "x");
        assertParsed("UPDATE t SET u = {-:k:`x`} WHERE id = 1", "UPDATE t SET u = {-?:`x`} WHERE id = 1", "k");
        assertParsed("SELECT * FROM t WHERE a = :a AND c = `x`", "SELECT * FROM t WHERE a = ? AND c = `x`", "a");
        assertParsed("SELECT * FROM t WHERE a = $$`$$ AND c = :c", "SELECT * FROM t WHERE a = $$`$$ AND c = ?", "c");
        assertParsed("SELECT * FROM t WHERE a = :x/* ` */", "SELECT * FROM t WHERE a = ?", "x");
        assertParsed("UPDATE t SET u = {f:: `x`} WHERE id = 1", "UPDATE t SET u = {f:: `x`} WHERE id = 1");

        final IllegalArgumentException mixed = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE a = :a AND b = `?`"));
        assertTrue(mixed.getMessage().startsWith("Cannot mix parameter styles"), mixed.getMessage());
    }

    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3 })
    public void privateUseCharactersAcrossProbeWindowDoNotCorruptBracketsOrBackticks(final int freeInWindow) {
        final StringBuilder literal = new StringBuilder();

        for (char ch = (char) 0xE000; ch <= (char) 0xE02F; ch++) {
            if (ch <= 0xE02F - freeInWindow) {
                literal.append(ch);
            }
        }

        literal.append((char) 0xE030).append((char) 0xE031);

        final String cql = "SELECT * FROM t WHERE a = '" + literal + "' AND m[:k] = :v AND b = '#`'";
        assertParsed(cql, "SELECT * FROM t WHERE a = '" + literal + "' AND m[?] = ? AND b = '#`'", "k", "v");
    }

    @Test
    public void backticksInsideMyBatisMarkerArePartOfPropertyName() {
        assertParsed("SELECT * FROM t WHERE a = #{`x`}", "SELECT * FROM t WHERE a = ?", "`x`");
        assertParsed("SELECT * FROM t WHERE a = #{a`b} AND c = #{c}", "SELECT * FROM t WHERE a = ? AND c = ?", "a`b", "c");
        assertParsed("UPDATE t SET u = {f:#{`x`}} WHERE id = 1", "UPDATE t SET u = {f:?} WHERE id = 1", "`x`");
        assertParsed("SELECT * FROM t WHERE a = #{x,jdbcType=`V`}", "SELECT * FROM t WHERE a = ?", "x");
    }

    // ---- MyBatis markers inside literals, glued keys/values, subscripts & metadata ----

    @Test
    public void unclosedMyBatisMarkerCannotConsumeTheNextPredicate() {
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("DELETE FROM t WHERE pk = #{pk,jdbcType=BIGINT AND ck = #{ck}"));
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET v = #{v WHERE id = #{id}"));
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE k = #{map[#{key}]}"));

        assertParsed("SELECT * FROM t WHERE k=#{map['#{key}']} AND v=#{v, /* #{ignored} */ jdbcType=TEXT}", "SELECT * FROM t WHERE k=? AND v=?",
                "map['#{key}']", "v");
        assertParsed("SELECT * FROM t WHERE k=#{map[\"#{key}\"]} AND v=#{map[$$#{key}$$]}", "SELECT * FROM t WHERE k=? AND v=?", "map[\"#{key}\"]",
                "map[$$#{key}$$]");
    }

    @Test
    public void myBatisPropertyKeysKeepSubscriptsQuotedCommasAndClosingBraces() {
        assertParsed("SELECT * FROM t WHERE id = #{ids[0]} AND l = [#{x}] AND n = #{a[1].name}", "SELECT * FROM t WHERE id = ? AND l = [?] AND n = ?", "ids[0]",
                "x", "a[1].name");
        assertParsed("SELECT * FROM t WHERE k=#{map['a,b']} AND v=#{map['}'],jdbcType=TEXT}", "SELECT * FROM t WHERE k=? AND v=?", "map['a,b']", "map['}']");
        assertParsed("UPDATE t SET m={#{keys[\"},\"]}:#{vals['it''s},here']}} WHERE id=#{id}", "UPDATE t SET m={?:?} WHERE id=?", "keys[\"},\"]",
                "vals['it''s},here']", "id");
        assertParsed("UPDATE t SET title=#{props[$$first}, ? :id$$],jdbcType=VARCHAR} WHERE id=#{id}", "UPDATE t SET title=? WHERE id=?",
                "props[$$first}, ? :id$$]", "id");
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE k=#{map['}']"));

        final String backslashInLiteral = "INSERT INTO t (c) VALUES ({'a\\b#{x}'})";
        final ParsedCql parsed = ParsedCql.parse(backslashInLiteral);
        assertEquals(backslashInLiteral, parsed.parameterizedCql());
        assertEquals(backslashInLiteral, parsed.originalCql());
        assertEquals(0, parsed.parameterCount());
        assertTrue(parsed.namedParameters().isEmpty());
    }

    @Test
    public void myBatisMarkersGluedToLiteralFieldSeparatorsAreRewritten() {
        assertParsed("UPDATE t SET addr = {street:#{street}, city:#{city}} WHERE id = #{id}", "UPDATE t SET addr = {street:?, city:?} WHERE id = ?", "street",
                "city", "id");
        assertParsed("UPDATE t SET m = m + {'k':#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {'k':?} WHERE id = ?", "v", "id");
        assertParsed("UPDATE t SET u = {a:{b:#{x[0]}}} WHERE id = #{id}", "UPDATE t SET u = {a:{b:?}} WHERE id = ?", "x[0]", "id");
        assertEquals("UPDATE t SET u = {'a:#{x}':1} WHERE id = ?", ParsedCql.parse("UPDATE t SET u = {'a:#{x}':1} WHERE id = #{id}").parameterizedCql());
        assertEquals(1, ParsedCql.parse("UPDATE t SET u = {a:'#{x}'} WHERE id = #{id}").parameterCount());
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET u = {a:#{x}} WHERE id = :id"));

        assertParsed("UPDATE t SET tags = tags + {#{tag}} WHERE id = #{id}", "UPDATE t SET tags = tags + {?} WHERE id = ?", "tag", "id");
        assertParsed("UPDATE t SET tags = tags + { #{tag} } WHERE id = #{id}", "UPDATE t SET tags = tags + { ? } WHERE id = ?", "tag", "id");

        assertParsed("INSERT INTO t (id, a) VALUES (#{id}, {a:#{a},b:#{b},c:#{c}})", "INSERT INTO t (id, a) VALUES (?, {a:?,b:?,c:?})", "id", "a", "b", "c");
        assertParsed("UPDATE t SET u = {a:{b:#{x},c:#{y}},d:#{z}} WHERE id = #{id}", "UPDATE t SET u = {a:{b:?,c:?},d:?} WHERE id = ?", "x", "y", "z", "id");
        assertParsed("UPDATE t SET u = {s:[#{x}],street:#{a}} WHERE id = #{id}", "UPDATE t SET u = {s:[?],street:?} WHERE id = ?", "x", "a", "id");
        assertParsed("UPDATE t SET l = [{k:#{x}}] WHERE id = #{id}", "UPDATE t SET l = [{k:?}] WHERE id = ?", "x", "id");
        assertParsed("UPDATE t SET m = {\"q\":#{v}} WHERE id = #{id}", "UPDATE t SET m = {\"q\":?} WHERE id = ?", "v", "id");
        assertParsed("UPDATE t SET u = {a :#{x}} WHERE id = #{id}", "UPDATE t SET u = {a :?} WHERE id = ?", "x", "id");
        assertParsed("SELECT * FROM t WHERE m = {k:#{v}} AND x = #{x}", "SELECT * FROM t WHERE m = {k:?} AND x = ?", "v", "x");
        assertParsed("UPDATE t SET m = m + {k:#{v}} WHERE id = #{id} IF m = {k:#{old}}", "UPDATE t SET m = m + {k:?} WHERE id = ? IF m = {k:?}", "v", "id",
                "old");
        assertParsed("INSERT INTO t (id, a) VALUES (#{id}, {s:#{a}}) USING TTL #{ttl}", "INSERT INTO t (id, a) VALUES (?, {s:?}) USING TTL ?", "id", "a",
                "ttl");
        assertParsed("BEGIN BATCH INSERT INTO t (id, a) VALUES (#{id}, {s:#{a}}); INSERT INTO t (id, a) VALUES (#{id2}, {s:#{b}}); APPLY BATCH",
                "BEGIN BATCH INSERT INTO t (id, a) VALUES (?, {s:?}); INSERT INTO t (id, a) VALUES (?, {s:?}); APPLY BATCH", "id", "a", "id2", "b");
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("INSERT INTO t (id, a) VALUES (?, {a:#{x}})"));
    }

    @Test
    public void myBatisGluedMarkersAcrossKeyKindsAndStatementShapes() {
        assertAll(parsed("UPDATE t SET m = m + {$$k$$:#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {$$k$$:?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + { $$k$$:#{v} } WHERE id = #{id}", "UPDATE t SET m = m + { $$k$$:? } WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + {'it''s':#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {'it''s':?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + {\"it\"\"s\":#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {\"it\"\"s\":?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + {'a\\':#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {'a\\':?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + {1:#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {1:?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + {-1:#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {-1:?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + {ключ:#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {ключ:?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + {'a':1,#{k}:#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {'a':1,?:?} WHERE id = ?", "k", "v", "id"),
                parsed("UPDATE t SET m = m + {k:#{v,jdbcType=INT}} WHERE id = #{id}", "UPDATE t SET m = m + {k:?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + {k:#{v, jdbcType=INT}} WHERE id = #{id}", "UPDATE t SET m = m + {k:?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + {k:#{ v }} WHERE id = #{id}", "UPDATE t SET m = m + {k:?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET m = m + {k:#{v},k2:#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {k:?,k2:?} WHERE id = ?", "v", "v", "id"),
                parsed("UPDATE t SET m = m + {k:#{v}}, n = n + {k2:#{w}} WHERE id = #{id}", "UPDATE t SET m = m + {k:?}, n = n + {k2:?} WHERE id = ?", "v", "w",
                        "id"),
                parsed("UPDATE t SET l = l + [{a:#{x}}, {b:#{y}}] WHERE id = #{id}", "UPDATE t SET l = l + [{a:?}, {b:?}] WHERE id = ?", "x", "y", "id"),
                parsed("UPDATE t SET tup = (#{a}, {k:#{v}}) WHERE id = #{id}", "UPDATE t SET tup = (?, {k:?}) WHERE id = ?", "a", "v", "id"),
                parsed("UPDATE t SET u = {a:{b:{c:#{x}}}} WHERE id = #{id}", "UPDATE t SET u = {a:{b:{c:?}}} WHERE id = ?", "x", "id"),
                parsed("UPDATE t SET m = m + {k:#{v}}", "UPDATE t SET m = m + {k:?}", "v"),
                parsed("UPDATE t SET m = m + {k:#{v}};", "UPDATE t SET m = m + {k:?}", "v"),
                parsed("INSERT INTO t (id, m) VALUES (#{id}, {k:#{v}}) IF NOT EXISTS", "INSERT INTO t (id, m) VALUES (?, {k:?}) IF NOT EXISTS", "id", "v"),
                parsed("UPDATE t SET m = m + {k:#{v}} WHERE id = #{id} IF EXISTS", "UPDATE t SET m = m + {k:?} WHERE id = ? IF EXISTS", "v", "id"),
                parsed("UPDATE t SET m = m + {k/* c */:#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {k :?} WHERE id = ?", "v", "id"),
                parsed("-- Keep comments\nUPDATE t SET m = m + {k/* c */:#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {k/* c */:?} WHERE id = ?", "v", "id"),
                parsed("-- Keep comments\nUPDATE t SET m = m + {k:#{v}/* :#{b} */} WHERE id = #{id}", "UPDATE t SET m = m + {k:?/* :#{b} */} WHERE id = ?", "v",
                        "id"),
                () -> assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET m = m + {k:#{}} WHERE id = #{id}")));

        assertParsed("UPDATE t SET u = {a: #{x}, b: #{y}} WHERE id = #{id}", "UPDATE t SET u = {a: ?, b: ?} WHERE id = ?", "x", "y", "id");
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("UPDATE t SET m = m + {k: #{}} WHERE id = #{id}"));
        assertParsed("UPDATE t SET m = m + {'a'':#{x}':1} WHERE id = #{id}", "UPDATE t SET m = m + {'a'':#{x}':1} WHERE id = ?", "id");
        assertParsed("SELECT * FROM t WHERE x = #{x} AND y = $$ {a:#{b}}", "SELECT * FROM t WHERE x = ? AND y = $$ {a:#{b}}", "x");
        assertParsed("SELECT * FROM t WHERE x = #{x} AND y = $$ { #{ k }:#{b} }", "SELECT * FROM t WHERE x = ? AND y = $$ { #{ k }:#{b} }", "x");
        assertParsed("SELECT * FROM t WHERE x = '{a:#{b}}' AND y = #{y}", "SELECT * FROM t WHERE x = '{a:#{b}}' AND y = ?", "y");
        assertParsed("SELECT * FROM t WHERE x = $${a:#{b}}$$ AND y = #{y}", "SELECT * FROM t WHERE x = $${a:#{b}}$$ AND y = ?", "y");
        assertParsed("-- Keep comments\nSELECT * FROM t /* {a:#{b}} */ WHERE y = #{y}", "SELECT * FROM t /* {a:#{b}} */ WHERE y = ?", "y");
    }

    @Test
    public void myBatisMapKeysGluedToValuesAndDollarQuotedValuesAreRewritten() {
        assertAll(parsed("UPDATE t SET m = {#{k}:$$v$$} WHERE id = #{id}", "UPDATE t SET m = {?:$$v$$} WHERE id = ?", "k", "id"),
                parsed("UPDATE t SET m = {'a':#{x},#{k}:$$v w$$} WHERE id = #{id}", "UPDATE t SET m = {'a':?,?:$$v w$$} WHERE id = ?", "x", "k", "id"),
                parsed("UPDATE t SET m = {#{k1}:$$a$$,#{k2,jdbcType=TEXT}:$$b$$} WHERE id = #{id}", "UPDATE t SET m = {?:$$a$$,?:$$b$$} WHERE id = ?", "k1",
                        "k2", "id"),
                parsed("UPDATE t SET m = {#{k}:$$a:'b$$} WHERE id = #{id}", "UPDATE t SET m = {?:$$a:'b$$} WHERE id = ?", "k", "id"),
                parsed("SELECT * FROM t WHERE v = $$abc #{x}", "SELECT * FROM t WHERE v = $$abc #{x}"),
                parsed("SELECT * FROM t WHERE k = #{k} AND v = $$abc #{x}:$$", "SELECT * FROM t WHERE k = ? AND v = $$abc #{x}:$$", "k"),
                parsed("UPDATE t SET m = {#{k}:$$a::b WHERE id = #{id}", "UPDATE t SET m = {?:$$a::b WHERE id = #{id}", "k"),
                parsed("UPDATE t SET m = {#{k}:#{v}} WHERE id = #{id}", "UPDATE t SET m = {?:?} WHERE id = ?", "k", "v", "id"),
                parsed("UPDATE t SET m = {#{k,jdbcType=TEXT}:#{v,jdbcType=INT}} WHERE id = #{id}", "UPDATE t SET m = {?:?} WHERE id = ?", "k", "v", "id"),
                parsed("UPDATE t SET m = {#{ k }:#{ v }} WHERE id = #{id}", "UPDATE t SET m = {?:?} WHERE id = ?", "k", "v", "id"),
                parsed("UPDATE t SET m = {outer:{#{k}:#{v}}} WHERE id = #{id}", "UPDATE t SET m = {outer:{?:?}} WHERE id = ?", "k", "v", "id"),
                parsed("UPDATE t SET m = {#{k1}:#{v1},#{k2}:#{v2}} WHERE id = #{id}", "UPDATE t SET m = {?:?,?:?} WHERE id = ?", "k1", "v1", "k2", "v2", "id"),
                parsed("UPDATE t SET s = {#{a},#{b}} WHERE id = #{id}", "UPDATE t SET s = {?,?} WHERE id = ?", "a", "b", "id"),
                parsed("UPDATE t SET m = {'{#{k}::v}':#{v}} WHERE id = #{id}", "UPDATE t SET m = {'{#{k}::v}':?} WHERE id = ?", "v", "id"),
                parsed("UPDATE t SET note = $${#{k}::v}$$ WHERE id = :id", "UPDATE t SET note = $${#{k}::v}$$ WHERE id = ?", "id"),
                parsed("UPDATE t SET m = {#{a::b}:#{v}} WHERE id = #{id}", "UPDATE t SET m = {?:?} WHERE id = ?", "a::b", "v", "id"),
                parsed("UPDATE t SET m = { #{a::b}:#{v} } WHERE id = #{id}", "UPDATE t SET m = { ?:? } WHERE id = ?", "a::b", "v", "id"),
                parsed("UPDATE t SET m = {#{keys[0]}:#{values[1]}} WHERE id = #{id}", "UPDATE t SET m = {?:?} WHERE id = ?", "keys[0]", "values[1]", "id"));
    }

    @Test
    public void myBatisValueGluedAfterMultiTokenKeyWithMetadataOrWhitespaceIsRewritten() {
        assertParsed("UPDATE t SET m = m + {'a':#{x}, #{k}:#{v}} WHERE id = #{id}", "UPDATE t SET m = m + {'a':?, ?:?} WHERE id = ?", "x", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{k1}:#{v1}, #{k2}:#{v2} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:?, ?:? } WHERE id = ?", "k1", "v1", "k2",
                "v2", "id");
        assertParsed("UPDATE t SET m = m + { #{k}:{a:#{v}} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:{a:?} } WHERE id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{k}:'x:#{y}' } WHERE id = #{id}", "UPDATE t SET m = m + { ?:'x:#{y}' } WHERE id = ?", "k", "id");

        assertParsed("UPDATE t SET m = m + { #{k,jdbcType=TEXT}:#{v} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{k,javaType=String}:#{v} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{k,javaType=String,jdbcType=TEXT}:#{v} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k", "v",
                "id");
        assertParsed("UPDATE t SET m = m + { #{k, javaType=String, jdbcType=VARCHAR}:#{v} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k",
                "v", "id");
        assertParsed("UPDATE t SET m = m + { #{k,jdbcType=TEXT}:#{v,jdbcType=INT} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k", "v",
                "id");
        assertParsed("UPDATE t SET m = m + { #{k, jdbcType=VARCHAR}:#{v} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k", "v", "id");

        assertParsed("UPDATE t SET m = m + { #{ k }:#{v} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{k }:#{v}} WHERE id = #{id}", "UPDATE t SET m = m + { ?:?} WHERE id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{ k}:#{v} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{ k }:#{ v } } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{ k , jdbcType=TEXT }:#{ v ,jdbcType=INT} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k",
                "v", "id");
        assertParsed("UPDATE t SET m = m + { #{k}:#{ v } } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{k}:#{v } } WHERE id = #{id}", "UPDATE t SET m = m + { ?:? } WHERE id = ?", "k", "v", "id");

        assertParsed("INSERT INTO t (id, m) VALUES (#{id}, { #{k,jdbcType=TEXT}:#{v} })", "INSERT INTO t (id, m) VALUES (?, { ?:? })", "id", "k", "v");
        assertParsed("SELECT * FROM t WHERE m = { #{ k }:#{v} } AND id = #{id}", "SELECT * FROM t WHERE m = { ?:? } AND id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{ k }:#{v} } WHERE id = #{id} IF m = { #{ k2 }:#{v2} }",
                "UPDATE t SET m = m + { ?:? } WHERE id = ? IF m = { ?:? }", "k", "v", "id", "k2", "v2");
        assertParsed(
                "BEGIN BATCH UPDATE t SET m = m + { #{ k }:#{v} } WHERE id = #{id}; INSERT INTO t (id, m) VALUES (#{id2}, { #{k2,jdbcType=TEXT}:#{v2} }); APPLY BATCH",
                "BEGIN BATCH UPDATE t SET m = m + { ?:? } WHERE id = ?; INSERT INTO t (id, m) VALUES (?, { ?:? }); APPLY BATCH", "k", "v", "id", "id2", "k2",
                "v2");

        assertParsed("UPDATE t SET m = m + { #{k1,jdbcType=TEXT}:#{v1}, #{k2}:#{v2,jdbcType=INT} } WHERE id = #{id}",
                "UPDATE t SET m = m + { ?:?, ?:? } WHERE id = ?", "k1", "v1", "k2", "v2", "id");
        assertParsed("UPDATE t SET m = m + { #{k1 }:#{v1},#{k2 }:#{v2} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:?,?:? } WHERE id = ?", "k1", "v1", "k2",
                "v2", "id");
        assertParsed("UPDATE t SET m = m + { #{ k }:{a:#{x}} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:{a:?} } WHERE id = ?", "k", "x", "id");
        assertParsed("UPDATE t SET m = m + { #{k,jdbcType=TEXT}:{a:#{x},b:#{y}} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:{a:?,b:?} } WHERE id = ?", "k",
                "x", "y", "id");
        assertParsed("UPDATE t SET m = {'a':{ #{ k }:#{v}}} WHERE id = #{id}", "UPDATE t SET m = {'a':{ ?:?}} WHERE id = ?", "k", "v", "id");
        assertParsed("UPDATE t SET m = m + { #{k}:{ a:#{x} } } WHERE id = #{id}", "UPDATE t SET m = m + { ?:{ a:? } } WHERE id = ?", "k", "x", "id");

        assertParsedLike("UPDATE t SET m = m + { #{k,jdbcType=TEXT}:#{v}:#{w} } WHERE id = #{id}", "UPDATE t SET m = m + { #{k}:#{v}:#{w} } WHERE id = #{id}");
        assertParsedLike("UPDATE t SET m = m + { #{ k }:#{v}:#{w} } WHERE id = #{id}", "UPDATE t SET m = m + { #{k}:#{v}:#{w} } WHERE id = #{id}");
        assertEquals(4, ParsedCql.parse("UPDATE t SET m = m + { #{ k }:#{v}:#{w} } WHERE id = #{id}").parameterCount());

        assertParsed("SELECT * FROM t WHERE x = #{a,jdbcType=INT}:#{b} AND id = #{id}", "SELECT * FROM t WHERE x = ?:#{b} AND id = ?", "a", "id");
        assertParsedLike("SELECT * FROM t WHERE x = #{ a }:#{b} AND id = #{id}", "SELECT * FROM t WHERE x = #{a}:#{b} AND id = #{id}");
        assertParsed("UPDATE t SET l = l + [ #{k,jdbcType=TEXT}:#{v} ] WHERE id = #{id}", "UPDATE t SET l = l + [ ?:#{v} ] WHERE id = ?", "k", "id");
        assertParsed("UPDATE t SET m = m + { #{ k }:'x:#{v}' } WHERE id = #{id}", "UPDATE t SET m = m + { ?:'x:#{v}' } WHERE id = ?", "k", "id");
        assertParsed("UPDATE t SET m = m + { #{ k }:{a:'#{x}'} } WHERE id = #{id}", "UPDATE t SET m = m + { ?:{a:'#{x}'} } WHERE id = ?", "k", "id");
        assertParsed("UPDATE t SET m = m + { #{k,jdbcType=TEXT}:$$x:#{v}$$ } WHERE id = #{id}", "UPDATE t SET m = m + { ?:$$x:#{v}$$ } WHERE id = ?", "k",
                "id");
        assertParsed("-- Keep comments\nUPDATE t SET m = m + { #{ k }/* :#{x} */:#{v} } WHERE id = #{id}",
                "UPDATE t SET m = m + { ?/* :#{x} */:? } WHERE id = ?", "k", "v", "id");
        assertFalse(
                ParsedCql.parse("-- Keep comments\nUPDATE t SET m = m + { #{ k /* }:#{x} */ }:#{v} } WHERE id = #{id}").namedParameters().containsValue("x"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "SELECT * FROM t WHERE v=:y#{z}", "SELECT * FROM t WHERE v=:\"y\"#{z}", "SELECT * FROM t WHERE v=?#{z}",
            "UPDATE t SET m = { #{k}::v } WHERE id = #{id}", "UPDATE t SET m = { #{k,jdbcType=TEXT}::v } WHERE id = #{id}",
            "UPDATE t SET m = {#{k}::v} WHERE id = :id", "UPDATE t SET m = {#{k}::v} WHERE id = #{id}",
            "UPDATE t SET m = {#{k,jdbcType=TEXT}::v} WHERE id = :id", "UPDATE t SET m = {#{ k }::v} WHERE id = :id",
            "UPDATE t SET m = {outer:{#{k}::v}} WHERE id = :id", "UPDATE t SET m = {#{k}:?} WHERE id = #{id}", "UPDATE t SET m = {#{k}:#{v}} WHERE id = :id",
            "UPDATE t SET m = {#{k}:#{v}} WHERE id = ?", "UPDATE t SET m = {#{}:#{v}} WHERE id = #{id}", "UPDATE t SET m = {#{k}:#{}} WHERE id = #{id}",
            "UPDATE t SET m = {#{k", "UPDATE t SET m = {#{k}:#{v", "UPDATE t SET m = m + { #{ k }:#{} } WHERE id = #{id}",
            "UPDATE t SET m = m + { #{k}:#{} } WHERE id = #{id}", "UPDATE t SET m = m + { #{ k }:#{v WHERE id = 1",
            "UPDATE t SET m = m + { #{k}:#{v WHERE id = 1", "UPDATE t SET m = m + { #{k,jdbcType=TEXT}:#{v} } WHERE id = ?",
            "UPDATE t SET m = m + { #{ k }:#{v} } WHERE id = :id", "UPDATE t SET m = m + { #{ k }:? } WHERE id = #{id}",
            "UPDATE t SET m = m + { #{ k }:#{v}, 'a':? } WHERE id = #{id}" })
    public void malformedAndMixedUnspacedMarkersAreRejected(final String cql) {
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql), cql);
    }

    // ---- Large glued inputs & randomized scanner invariants ----

    @Test
    public void manyGluedLiteralMarkersKeepAllNamesAndDelimiters() {
        final int fieldCount = 4_000;
        final StringBuilder query = new StringBuilder("UPDATE t SET address={");
        final StringBuilder expected = new StringBuilder("UPDATE t SET address={");

        for (int i = 0; i < fieldCount; i++) {
            if (i > 0) {
                query.append(',');
                expected.append(',');
            }

            query.append('f').append(i).append(":#{p").append(i).append('}');
            expected.append('f').append(i).append(":?");
        }

        final ParsedCql parsed = ParsedCql.parse(query.append("} WHERE id=#{id}").toString());
        assertEquals(expected.append("} WHERE id=?").toString(), parsed.parameterizedCql());
        assertEquals(fieldCount + 1, parsed.parameterCount());

        for (int i = 0; i < fieldCount; i++) {
            assertEquals("p" + i, parsed.namedParameters().get(i));
        }

        assertEquals("id", parsed.namedParameters().get(fieldCount));
    }

    @Test
    public void longMyBatisMetadataAndAdjacentMarkersKeepBoundaries() {
        final String metadata = "jdbcType=TEXT,".repeat(4_000);
        final ParsedCql parsed = ParsedCql.parse("SELECT * FROM t WHERE id=#{ ids[0]," + metadata + "mode=IN}#{next}#{ last }");
        assertEquals("SELECT * FROM t WHERE id=???", parsed.parameterizedCql());
        assertEquals(3, parsed.parameterCount());
        assertEquals("ids[0]", parsed.namedParameters().get(0));
        assertEquals("next", parsed.namedParameters().get(1));
        assertEquals("last", parsed.namedParameters().get(2));
        assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse("SELECT * FROM t WHERE id=#{id," + metadata));
    }

    @Test
    public void seededMarkerCountInvariant() {
        final Random random = new Random(20261102L);

        for (int t = 0; t < 3000; t++) {
            final int style = random.nextInt(3);
            final StringBuilder sb = new StringBuilder(random.nextBoolean() ? "SELECT * FROM t WHERE " : "UPDATE t SET v = 1 WHERE ");
            int expected = 0;

            for (int k = 0, terms = 1 + random.nextInt(5); k < terms; k++) {
                if (k > 0) {
                    sb.append(random.nextBoolean() ? " AND " : " AND" + COMMENTS[random.nextInt(COMMENTS.length)]);
                }

                sb.append('c').append(k).append(OPERATORS[random.nextInt(OPERATORS.length)]);

                switch (random.nextInt(5)) {
                    case 0 -> sb.append(LITERALS[random.nextInt(LITERALS.length)]);
                    case 1 -> {
                        sb.append('(').append(marker(style, random)).append(", ").append(LITERALS[random.nextInt(LITERALS.length)]).append(')');
                        expected++;
                    }
                    case 2 -> {
                        sb.append('[').append(marker(style, random)).append(']');
                        expected++;
                    }
                    case 3 -> {
                        final boolean map = random.nextBoolean();
                        final String separator = random.nextBoolean() ? ": " : ":";
                        final String comma = random.nextBoolean() ? ", " : ",";
                        sb.append('{');

                        for (int f = 0, fields = 1 + random.nextInt(3); f < fields; f++) {
                            if (f > 0) {
                                sb.append(comma);
                            }

                            sb.append(map ? new String[] { "'k'", "'a:b'", "1", "'{'", "'}'", "$$k:$$" }[random.nextInt(6)]
                                    : new String[] { "f", "g1", "\"F\"" }[random.nextInt(3)]).append(separator);

                            switch (random.nextInt(5)) {
                                case 0 -> sb.append(LITERALS[random.nextInt(LITERALS.length)]);
                                case 1 -> {
                                    sb.append('(').append(marker(style, random)).append(", ").append(marker(style, random)).append(')');
                                    expected += 2;
                                }
                                case 2 -> {
                                    sb.append('[').append(marker(style, random)).append(']');
                                    expected++;
                                }
                                case 3 -> {
                                    sb.append("1 + ").append(marker(style, random));
                                    expected++;
                                }
                                default -> {
                                    sb.append(marker(style, random));
                                    expected++;
                                }
                            }
                        }

                        sb.append('}');
                    }
                    default -> {
                        sb.append(marker(style, random));
                        expected++;
                    }
                }

                sb.append(COMMENTS[random.nextInt(COMMENTS.length)]);
            }

            if (random.nextBoolean()) {
                sb.append(';');
            }

            final String cql = sb.toString();
            final ParsedCql parsed = ParsedCql.parse(cql);
            final int[] counts = countQuestionAndNamedMarkers(parsed.parameterizedCql());

            assertEquals(expected, parsed.parameterCount(), cql);
            assertEquals(expected, counts[0], () -> cql + " -> " + parsed.parameterizedCql());
            assertEquals(0, counts[1], () -> cql + " -> " + parsed.parameterizedCql());
            assertEquals(style == 0 ? 0 : expected, parsed.namedParameters().size(), cql);
        }
    }

    @Test
    public void randomizedScannerInvariants() {
        final Random random = new Random(20261216L);

        for (int i = 0; i < 20_000; i++) {
            final StringBuilder sb = new StringBuilder(FUZZ_PREFIXES[random.nextInt(FUZZ_PREFIXES.length)]);

            for (int j = 1 + random.nextInt(14); j > 0; j--) {
                sb.append(FUZZ_TOKENS[random.nextInt(FUZZ_TOKENS.length)]);
            }

            final String cql = sb.toString();
            final ParsedCql parsed;

            try {
                parsed = ParsedCql.parse(cql, null);
            } catch (final IllegalArgumentException e) {
                continue;
            } catch (final RuntimeException e) {
                fail("Unexpected " + e + " for: " + cql, e);
                return;
            }

            final int count = parsed.parameterCount();
            final int names = parsed.namedParameters().size();
            assertTrue(names == 0 || names == count, () -> cql + " -> " + parsed.namedParameters() + ", count " + count);
            assertEquals(count, countQuestionMarkers(parsed.parameterizedCql()), () -> cql + " -> " + parsed.parameterizedCql());
        }
    }

    // ---- Helpers & fuzz corpora ----

    private static final char NL = '\n';

    private static final String[] LITERALS = { "'s'", "'it''s :z ?'", "\"Col:x\"", "$$ :d ? ' -- $$", "'\\'", "'a\\'", "1", "-1", "0x0A", "'[x]'", "'{k}'",
            "'#'", "$$[ ]$$" };

    private static final String[] COMMENTS = { "", " -- c :q ?" + NL, " /* :q ? ' */ ", " // c :q '" + NL, " ", NL + "  " };

    private static final String[] OPERATORS = { " = ", "=", " > ", ">=", " != ", " IN ", " CONTAINS " };

    private static final String[] FUZZ_PREFIXES = { "SELECT ", "UPDATE t SET ", "DELETE FROM t WHERE ", "INSERT INTO t (a) VALUES (", "BEGIN BATCH ",
            "-- Keep comments\nSELECT ", "/* c */ SELECT " };

    private static final String[] FUZZ_TOKENS = { "{", "}", "[", "]", "(", ")", ":", "::", ":a", ":b", "#{", "#{a}", "#{b,jdbcType=X}", "'", "''", "'x'", "\"",
            "\"\"", "\"q\"", "$$", "$$v$$", "?", "--", "//", "/*", "*/", "\n", " ", "  ", ",", "..", "`", "a", "IN", "TTL", "LIMIT", "+", "-", "=", "\\", "é",
            "😀", ";", "#", "*", "/", "1", "\t", "\r\n", "KEY", "x", ".", "%", "$", "{a: ", "{:k: ", ", ", "(int) ", "m[", ":a..:b", "{f::x}", "{#{k}:#{v}}",
            " :c", "{ ", " }", "(1, 2)", "'it''s'", "\"a\"\"b\"", "$$a$b$$", "/* x */", "-- c\n", "l + [", "IN:ids", "TTL#{t}" };

    private static String marker(final int style, final Random random) {
        return switch (style) {
            case 0 -> "?";
            case 1 -> new String[] { ":a", ":bb", ":c1", ":\"Q\"" }[random.nextInt(4)];
            default -> new String[] { "#{x}", "#{ y , jdbcType=INT }", "#{z.w}" }[random.nextInt(3)];
        };
    }

    private static int[] countQuestionAndNamedMarkers(final String cql) {
        int questionMarks = 0;
        int named = 0;

        for (int i = 0, n = cql.length(); i < n; i++) {
            final char c = cql.charAt(i);

            if (c == '\'' || c == '"') {
                for (i++; i < n; i++) {
                    if (cql.charAt(i) == c) {
                        if (i + 1 < n && cql.charAt(i + 1) == c) {
                            i++;
                        } else {
                            break;
                        }
                    }
                }
            } else if (c == '$' && i + 1 < n && cql.charAt(i + 1) == '$') {
                final int end = cql.indexOf("$$", i + 2);
                i = end < 0 ? n : end + 1;
            } else if ((c == '-' || c == '/') && i + 1 < n && cql.charAt(i + 1) == c) {
                while (i < n && cql.charAt(i) != NL) {
                    i++;
                }
            } else if (c == '/' && i + 1 < n && cql.charAt(i + 1) == '*') {
                final int end = cql.indexOf("*/", i + 2);
                i = end < 0 ? n : end + 1;
            } else if (c == '?') {
                questionMarks++;
            } else if (c == ':' && i + 1 < n && Character.isLetter(cql.charAt(i + 1))
                    && (i == 0 || !Character.isLetterOrDigit(cql.charAt(i - 1)) && ":'\"".indexOf(cql.charAt(i - 1)) < 0)) {
                named++;
            }
        }

        return new int[] { questionMarks, named };
    }

    private static int countQuestionMarkers(final String cql) {
        int markers = 0;

        for (int i = 0; i < cql.length(); i++) {
            final char ch = cql.charAt(i);

            if (ch == '\'' || ch == '"') {
                i = CqlText.skipQuoted(cql, i, ch);
            } else if (cql.startsWith("$$", i)) {
                i = CqlText.skipDollarQuoted(cql, i);
            } else if (cql.startsWith("/*", i)) {
                i = CqlText.skipBlockComment(cql, i, cql.length());
            } else if (ch == '?') {
                markers++;
            }
        }

        return markers;
    }

    private static Executable parsed(final String cql, final String expectedCql, final String... expectedNames) {
        return () -> assertParsed(cql, expectedCql, expectedNames);
    }

    private static void assertParsed(final String cql, final String expectedCql, final String... expectedNames) {
        final ParsedCql parsed = ParsedCql.parse(cql);
        assertEquals(expectedCql, parsed.parameterizedCql(), cql);
        assertEquals(expectedNames.length, parsed.parameterCount(), cql);
        assertEquals(expectedNames.length, parsed.namedParameters().size(), cql);

        for (int i = 0; i < expectedNames.length; i++) {
            assertEquals(expectedNames[i], parsed.namedParameters().get(i), cql);
        }
    }

    private static void assertParsedLike(final String cql, final String singleTokenForm) {
        final ParsedCql parsed = ParsedCql.parse(cql);
        final ParsedCql expected = ParsedCql.parse(singleTokenForm);
        assertEquals(expected.parameterizedCql(), parsed.parameterizedCql(), cql);
        assertEquals(expected.parameterCount(), parsed.parameterCount(), cql);
        assertEquals(expected.namedParameters(), parsed.namedParameters(), cql);
    }
}
