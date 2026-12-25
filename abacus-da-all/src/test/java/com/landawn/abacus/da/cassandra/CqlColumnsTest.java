/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Predicate;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.util.NamingPolicy;

public class CqlColumnsTest extends TestBase {

    @Test
    public void resolvesEachInternalColumnNameToItsOwnProperty() {
        int checked = 0;

        for (final Class<?> type : List.of(FirstNames.class, UserIds.class, Acronyms.class)) {
            final BeanInfo beanInfo = ParserUtil.getBeanInfo(type);

            for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
                final List<String> props = new ArrayList<>();
                final List<String> columns = new ArrayList<>();

                for (final PropInfo prop : beanInfo.propInfoList) {
                    props.add(prop.name);
                    columns.add(CqlBuilder.unmappedColumnName(prop.name, policy).toLowerCase(Locale.ROOT));
                }

                if (new HashSet<>(columns).size() != columns.size()) {
                    continue;
                }

                checked++;
                final var all = CqlColumns.of(type).resolver(columns.size(), columns::get, false);

                for (int i = 0; i < columns.size(); i++) {
                    final String column = columns.get(i);
                    assertEquals(props.get(i), propertyOf(beanInfo, all.apply(i)), type.getSimpleName() + " " + policy + " " + columns);
                    assertEquals(props.get(i), propertyOf(beanInfo, CqlColumns.of(type).resolver(1, k -> column, false).apply(0)),
                            type.getSimpleName() + " " + policy + " " + column);
                }
            }
        }

        assertTrue(checked >= 3, "checked " + checked);
    }

    @Test
    public void rejectsUnquotedCaseFoldedCollisionsAndPreservesQuotedDistinctNames() {
        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> CqlColumns.of(TwoUpperColumns.class).resolver(1, i -> "upc", false).apply(0)),
                () -> assertThrows(IllegalArgumentException.class, () -> CqlColumns.of(UpperAndFieldColumn.class).resolver(1, i -> "upc", false).apply(0)),
                () -> assertThrows(IllegalArgumentException.class, () -> CqlColumns.of(CaseSensitivePair.class).resolver(1, i -> "upc", false).apply(0)),
                () -> {
                    final var both = CqlColumns.of(CaseSensitivePair.class).resolver(2, i -> i == 0 ? "UPC" : "upc", false);
                    assertEquals("code", both.apply(0));
                    assertEquals("label", both.apply(1));
                }, () -> {
                    final var quoted = CqlColumns.of(QuotedDistinctColumn.class).resolver(2, i -> i == 0 ? "UPC" : "upc", false);
                    assertEquals("upper", quoted.apply(0));
                    assertEquals("upc", quoted.apply(1));
                    assertEquals("upc", CqlColumns.of(QuotedDistinctColumn.class).resolver(1, i -> "upc", false).apply(0));
                });
    }

    @Test
    public void targetsKeyColumnMatchesPhysicalQuotedAndWhitespaceSpellings() {
        final Predicate<String> targetsKey = CqlColumns.targetsKeyColumn(KeyColumnBean.class, NamingPolicy.SNAKE_CASE, Set.of("userId"));
        assertAll(() -> assertTrue(targetsKey.test("userId")), () -> assertTrue(targetsKey.test("user_id")), () -> assertTrue(targetsKey.test("USER_ID")),
                () -> assertTrue(targetsKey.test("\"user_id\"")), () -> assertTrue(targetsKey.test("  user_id  ")),
                () -> assertFalse(targetsKey.test("\"USER_ID\"")), () -> assertFalse(targetsKey.test("displayName")),
                () -> assertFalse(targetsKey.test("display_name")), () -> assertFalse(targetsKey.test(null)),
                () -> assertFalse(CqlColumns.targetsKeyColumn(KeyColumnBean.class, NamingPolicy.SNAKE_CASE, Set.of()).test("userId")),
                () -> assertFalse(CqlColumns.targetsKeyColumn(KeyColumnBean.class, NamingPolicy.SNAKE_CASE, null).test("userId")));
    }

    // ---- Helpers & fixtures ----

    private static String propertyOf(final BeanInfo beanInfo, final String name) {
        assertNotNull(name);
        final PropInfo prop = beanInfo.getPropInfo(name);
        return prop == null ? null : prop.name;
    }

    public static class FirstNames {
        private String firstName;
        private String firstname;

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String v) {
            firstName = v;
        }

        public String getFirstname() {
            return firstname;
        }

        public void setFirstname(final String v) {
            firstname = v;
        }
    }

    public static class UserIds {
        private String userID;
        private String user_id;

        public String getUserID() {
            return userID;
        }

        public void setUserID(final String v) {
            userID = v;
        }

        public String getUser_id() {
            return user_id;
        }

        public void setUser_id(final String v) {
            user_id = v;
        }
    }

    public static class Acronyms {
        private String htmlText;
        private String x_1;

        public String getHtmlText() {
            return htmlText;
        }

        public void setHtmlText(final String v) {
            htmlText = v;
        }

        public String getX_1() {
            return x_1;
        }

        public void setX_1(final String v) {
            x_1 = v;
        }
    }

    public record TwoUpperColumns(@Column("UPC") String a, @Column("Upc") String b) {
    }

    public record UpperAndFieldColumn(@Column("UPC") String label, String upc) {
    }

    public record QuotedDistinctColumn(@Column("\"UPC\"") String upper, String upc) {
    }

    public record CaseSensitivePair(@Column("UPC") Long code, @Column("upc") String label) {
    }

    @Table("users")
    public static class KeyColumnBean {
        @Id
        @Column("user_id")
        private String userId;
        private String displayName;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getDisplayName() {
            return displayName;
        }

        public void setDisplayName(final String displayName) {
            this.displayName = displayName;
        }
    }
}
