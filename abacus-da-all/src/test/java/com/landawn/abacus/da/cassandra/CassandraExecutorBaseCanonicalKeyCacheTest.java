/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.Tuple;

/**
 * {@code CassandraExecutorBase.canonicalKeyPropNames} was recomputed on every call (per row of a
 * batch update; a key registered under another spelling than its property allocated an ArrayList and a HashSet each time).
 * It is now cached next to the {@code entityKeyNamesMap} entry it is derived from and must stay consistent with that entry
 * under {@code registerKeys(...)} and removal.
 */
public class CassandraExecutorBaseCanonicalKeyCacheTest {

    /**
     * Property {@code URL} (field {@code URL}, getter {@code getURL()}). {@code registerKeys(["url"])} stores the key under the
     * property name {@code "URL"} (it stored the getter-derived name, {@code "url"} with abacus-common before 8.3.5), so the
     * tests that need a key name of another spelling put the entry into the key registry themselves.
     */
    public static class UrlKeyRow {
        private String URL;
        private String label;
        private String note;

        public String getURL() {
            return URL;
        }

        public void setURL(final String url) {
            URL = url;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }

        public String getNote() {
            return note;
        }

        public void setNote(final String note) {
            this.note = note;
        }
    }

    public static class IdRow {
        @Id
        private String id;
        private String label;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    /**
     * Property {@code userID} (field {@code userID}); its getter {@code getUserId()} is spelled differently and derives the
     * name {@code userId}, which {@code registerKeys} must not store.
     */
    public static class MismatchedGetterKeyRow {
        private String userID;
        private String label;

        public String getUserId() {
            return userID;
        }

        public void setUserId(final String userId) {
            userID = userId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    /** Simulates a subclass storing a key under the getter spelling in the protected registry. */
    private static void seedKey(final Class<?> entityClass, final String keyName) {
        CassandraExecutorBase.entityKeyNamesMap.put(entityClass, Tuple.of(ImmutableList.of(keyName), ImmutableSet.of(keyName)));
    }

    @Test
    @SuppressWarnings("deprecation")
    void namedKeysResolveAliasesOfTheRegistrationAndPreservePositionalOrder() {
        final Class<?> type = MismatchedGetterKeyRow.class;
        try {
            for (final String registered : List.of("userId", "userID", "user_id")) {
                for (final boolean direct : List.of(true, false)) {
                    if (direct) {
                        seedKey(type, registered);
                    } else {
                        CassandraExecutorBase.registerKeys(type, List.of(registered));
                    }
                    final var positional = CassandraExecutorBase.idsToCondition(type, "x");
                    for (final String supplied : List.of("userId", "userID", "user_id")) {
                        assertEquals(positional, CassandraExecutorBase.idsToCondition(type, Map.of(supplied, "x")));
                    }
                }
            }

            CassandraExecutorBase.entityKeyNamesMap.put(type, Tuple.of(ImmutableList.of("userId", "label"), ImmutableSet.of("userId", "label")));
            assertEquals(CassandraExecutorBase.idsToCondition(type, "x", "y"),
                    CassandraExecutorBase.idsToCondition(type, Map.of("label", "y", "user_id", "x")));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.idsToCondition(type, Map.of("userID", "x", "user_id", "y")));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.idsToCondition(type, Map.of("other", "x", "label", "y")));

            CassandraExecutorBase.entityKeyNamesMap.put(type, Tuple.of(ImmutableList.of("userId", "userID"), ImmutableSet.of("userId", "userID")));
            assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.idsToCondition(type, Map.of("userId", "x", "userID", "y")));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(type);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testCanonicalKeyNamesAreCachedAndFollowRegisterKeys() {
        try {
            // The key is registered under a spelling ("url") that is not its property name ("URL").
            seedKey(UrlKeyRow.class, "url");

            final List<String> first = CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class);
            assertEquals(List.of("url"), CassandraExecutorBase.getKeyNames(UrlKeyRow.class));
            assertEquals(List.of("url", "URL"), first);
            assertEquals(Set.of("url", "URL"), CassandraExecutorBase.canonicalKeyPropNameSet(UrlKeyRow.class));
            // Cached: the same instances on every call (the expansion was a new ArrayList and HashSet per call), and
            // immutable, since they are shared.
            assertSame(first, CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class));
            assertSame(CassandraExecutorBase.canonicalKeyPropNameSet(UrlKeyRow.class), CassandraExecutorBase.canonicalKeyPropNameSet(UrlKeyRow.class));
            assertThrows(UnsupportedOperationException.class, () -> first.add("label"));
            assertThrows(UnsupportedOperationException.class, () -> CassandraExecutorBase.canonicalKeyPropNameSet(UrlKeyRow.class).add("label"));

            // The cached names drive the default SET list and the primary-key check.
            assertEquals(Set.of("label", "note"), Set.copyOf(CassandraExecutorBase.defaultUpdatePropNames(UrlKeyRow.class)));
            assertEquals("UPDATE url_key_row SET label = ?, note = ? WHERE url = ?", PSC.update(UrlKeyRow.class).where(Filters.eq("url", 1)).build().query());

            // registerKeys(...) replaces the entry: the cache must follow, not serve the earlier key.
            CassandraExecutorBase.registerKeys(UrlKeyRow.class, List.of("label"));
            assertEquals(List.of("label"), CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class));
            assertEquals(Set.of("label"), CassandraExecutorBase.canonicalKeyPropNameSet(UrlKeyRow.class));
            assertEquals(Set.of("URL", "note"), Set.copyOf(CassandraExecutorBase.defaultUpdatePropNames(UrlKeyRow.class)));
            assertEquals("UPDATE url_key_row SET url = ?, note = ? WHERE label = ?", PSC.update(UrlKeyRow.class).where(Filters.eq("label", 1)).build().query());

            // An entry removed from entityKeyNamesMap is resolved again (no @Id here: no key), and so is the cache.
            CassandraExecutorBase.entityKeyNamesMap.remove(UrlKeyRow.class);
            assertEquals(List.of(), CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class));

            // An equal entry installed anew is a new entry: recomputed (an equal list, not the earlier instance), then cached.
            seedKey(UrlKeyRow.class, "url");
            final List<String> again = CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class);
            assertEquals(first, again);
            assertNotSame(first, again);
            assertSame(again, CassandraExecutorBase.canonicalKeyPropNames(UrlKeyRow.class));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(UrlKeyRow.class);
        }
    }

    /**
     * Through {@code registerKeys}, a getter spelled differently from its backing field is registered under the property
     * name, not the method-derived one, so the canonical names are the key names themselves; a registry entry holding the
     * derived name (as {@code registerKeys} stored it) is expanded by the property name, and cached.
     */
    @Test
    @SuppressWarnings("deprecation")
    public void testKeyOfAGetterSpelledDifferentlyFromItsFieldIsRegisteredUnderThePropertyName() throws Exception {
        try {
            final String derived = Beans.getPropNameByMethod(MismatchedGetterKeyRow.class.getMethod("getUserId"));
            assertEquals("userId", derived);
            assertEquals("userID", ParserUtil.getBeanInfo(MismatchedGetterKeyRow.class).getPropInfo(derived).name);

            for (final String spelling : List.of("userID", "userId")) {
                CassandraExecutorBase.registerKeys(MismatchedGetterKeyRow.class, List.of(spelling));

                final List<String> keyNames = CassandraExecutorBase.getKeyNames(MismatchedGetterKeyRow.class);
                assertEquals(List.of("userID"), keyNames, spelling);
                assertSame(keyNames, CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterKeyRow.class), spelling);
                assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNames(MismatchedGetterKeyRow.class)));
                assertEquals("UPDATE mismatched_getter_key_row SET label = ? WHERE user_id = ?",
                        PSC.update(MismatchedGetterKeyRow.class).where(Filters.eq("userID", 1)).build().query());
            }

            seedKey(MismatchedGetterKeyRow.class, derived);

            final List<String> keyNames = CassandraExecutorBase.getKeyNames(MismatchedGetterKeyRow.class);
            final List<String> canonical = CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterKeyRow.class);
            assertEquals(List.of("userId"), keyNames);
            assertEquals(List.of("userId", "userID"), canonical);
            assertNotSame(keyNames, canonical);
            assertSame(canonical, CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterKeyRow.class));
            assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNames(MismatchedGetterKeyRow.class)));
            assertEquals("UPDATE mismatched_getter_key_row SET label = ? WHERE user_id = ?",
                    PSC.update(MismatchedGetterKeyRow.class).where(Filters.eq("userId", 1)).build().query());
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(MismatchedGetterKeyRow.class);
        }
    }

    @Test
    public void testCanonicalKeyNamesWithoutAnotherSpellingAreTheKeyNamesThemselves() {
        assertSame(CassandraExecutorBase.getKeyNames(IdRow.class), CassandraExecutorBase.canonicalKeyPropNames(IdRow.class));
        assertEquals(List.of("id"), CassandraExecutorBase.canonicalKeyPropNames(IdRow.class));
        assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.canonicalKeyPropNames(null));
    }
}
