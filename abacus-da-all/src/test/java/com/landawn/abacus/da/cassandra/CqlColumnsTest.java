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
import com.landawn.abacus.annotation.Transient;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.parser.ParserUtil.BeanInfo;
import com.landawn.abacus.parser.ParserUtil.PropInfo;
import com.landawn.abacus.util.NamingPolicy;
import java.util.Map;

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

    @Test
    public void handlesDuplicateTransientQuotedAndAmbiguousColumnDeclarations() {
        // Duplicate unquoted and quoted @Column declarations plus transient @Column declarations
        assertAll(
                () -> assertThrows(IllegalArgumentException.class,
                        () -> CqlColumns.of(DuplicateAndTransientColumns.class).resolver(1, i -> "dup", false).apply(0)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> CqlColumns.of(DuplicateAndTransientColumns.class).resolver(1, i -> "qdup", false).apply(0)),
                // Exact lowercase duplicate plus uppercase alias (exactOwner != null && collisions.contains(folded))
                () -> assertThrows(IllegalArgumentException.class,
                        () -> CqlColumns.of(ExactDuplicateAndUpperAlias.class).resolver(1, i -> "upc", false).apply(0)),
                // Quoted lowercase colliding with unannotated field and unquoted @Column
                () -> assertThrows(IllegalArgumentException.class, () -> CqlColumns.of(QuotedLowerAndField.class).resolver(1, i -> "upc", false).apply(0)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> CqlColumns.of(QuotedLowerAndUnquotedUpper.class).resolver(1, i -> "upc", false).apply(0)),
                // Unannotated transient field with same folded name as @Column("UPC") does not collide
                () -> assertEquals("upc", CqlColumns.of(UpperAndTransientField.class).resolver(1, i -> "upc", false).apply(0)),
                // Quoted column matching a field name with underscore (quoted.contains(prop.name) on snake != camel)
                () -> assertEquals("a", CqlColumns.of(QuotedSnakeField.class).resolver(1, i -> "first_name", false).apply(0)),
                // Field with camel/snake collision and explicit marker / null name / Map fast path
                () -> {
                    final var mapResolver = CqlColumns.of(Map.class).resolver(1, i -> "any", false);
                    assertEquals("any", mapResolver.apply(0));
                }, () -> {
                    final var explicit = CqlColumns.of(QuotedDistinctColumn.class).resolver(1, i -> i == 0 ? null : "upc", true);
                    assertEquals(null, explicit.apply(0));
                }, () -> {
                    final var shadowedExplicit = CqlColumns.of(QuotedLowerAndField.class).resolver(1, i -> "upc", true);
                    assertEquals("upc", shadowedExplicit.apply(0));
                }, () -> {
                    final var unshadowedExplicit = CqlColumns.of(QuotedDistinctColumn.class).resolver(1, i -> "upc", true);
                    assertEquals("upc", unshadowedExplicit.apply(0));
                }, () -> {
                    // Double underscore lowercase property where !prop.name.equals(snake)
                    assertNotNull(CqlColumns.of(DoubleUnderscoreBean.class).resolver(1, i -> "a__b", false).apply(0));
                    // Bean with conditionalCollisions matching a property name
                    assertThrows(IllegalArgumentException.class,
                            () -> CqlColumns.of(ConditionalCollisionPropName.class).resolver(1, i -> "upc", false).apply(0));
                    // Bean with userId and userid (columns.containsKey(snake) where declared.get(names.get(snake)) != snake)
                    assertNotNull(CqlColumns.of(UserIdAndUserid.class).resolver(1, i -> "userid", false).apply(0));
                    // Duplicate @Column + snake==camel collision in same bean (L153 declared != null) + two unannotated folded fields (L157)
                    assertThrows(IllegalArgumentException.class, () -> CqlColumns.of(DuplicateAndSnakeCollision.class).resolver(1, i -> "upc", false).apply(0));
                    assertNotNull(CqlColumns.of(TwoUnannotatedFolded.class).resolver(1, i -> "upc", false).apply(0));
                    // Quoted lowercase + two duplicate unquoted uppercase @Columns (L179 !prop.name.equals(columns.get(column)))
                    assertThrows(IllegalArgumentException.class, () -> CqlColumns.of(QuotedAndDuplicateUpper.class).resolver(1, i -> "upc", false).apply(0));
                    // Transient snake_case field (L168 !columns.containsKey) and renamed alternative (L199)
                    assertNotNull(CqlColumns.of(TransientSnakeAndRenamedAlt.class).resolver(1, i -> "first_name", false).apply(0));
                    assertNotNull(CqlColumns.of(RenamedCompanionBean.class).resolver(1, i -> "first_name", false).apply(0));
                    // Plain bean with empty properties/ambiguous/disambiguators (L228)
                    assertEquals("a", CqlColumns.of(PlainSimpleBean.class).resolver(1, i -> "a", false).apply(0));
                });
    }

    @Test
    public void rejectsRecordWithConflictingAccessors() {
        assertThrows(IllegalArgumentException.class, () -> CqlColumns.of(ConflictingRecord.class));
    }

    @Test
    public void checkDistinctAssignmentTargetsTargetsKeyColumnAndStripPaddingCoverEdgeCases() {
        // checkDistinct early returns
        CqlColumns.checkDistinct(KeyColumnBean.class, NamingPolicy.SNAKE_CASE, null, Set.of());
        CqlColumns.checkDistinct(KeyColumnBean.class, NamingPolicy.SNAKE_CASE, List.of(), Set.of());
        CqlColumns.checkDistinct(KeyColumnBean.class, NamingPolicy.SNAKE_CASE, List.of("displayName"), Set.of());
        CqlColumns.checkDistinct(KeyColumnBean.class, NamingPolicy.SNAKE_CASE, List.of("displayName"), Set.of("userId"));
        assertThrows(IllegalArgumentException.class,
                () -> CqlColumns.checkDistinct(KeyColumnBean.class, NamingPolicy.SNAKE_CASE, List.of("userId"), Set.of("userId")));

        // assignmentTargets: null policy, null type, non-bean type, non-String elements, subscript expressions, previous key collision
        final Set<String> targets = CqlColumns.assignmentTargets(null, null, List.of("display_name", 123, "tags['Key']"), Set.of("tags['Key']"), Set.of());
        assertEquals(Set.of("display_name"), targets);
        assertEquals(Set.of("a"), CqlColumns.assignmentTargets(Map.class, NamingPolicy.SNAKE_CASE, List.of("a"), Set.of(), Set.of()));
        assertThrows(IllegalArgumentException.class,
                () -> CqlColumns.assignmentTargets(KeyColumnBean.class, NamingPolicy.SNAKE_CASE, List.of("displayName"), Set.of("userId"), Set.of("user_id")));

        // targetsKeyColumn: null type, Map.class, null policy, subscript key, subscript probe
        final Predicate<String> mapKeyPred = CqlColumns.targetsKeyColumn(Map.class, null, Set.of("userId"));
        assertTrue(mapKeyPred.test("user_id"));
        assertFalse(mapKeyPred.test("tags['Key']"));
        assertFalse(CqlColumns.targetsKeyColumn(null, null, Set.of("tags['Key']")).test("a"));

        // stripPadding: empty, all padding, leading/trailing NBSP, no padding
        assertEquals("", CqlColumns.stripPadding(""));
        assertEquals("", CqlColumns.stripPadding(" \t\u00A0 "));
        assertEquals("abc", CqlColumns.stripPadding("\u00A0abc\u00A0"));
        assertEquals("abc", CqlColumns.stripPadding("abc"));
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

    public static class DuplicateAndTransientColumns {
        @Column("dup")
        private String a;
        @Column("dup")
        private String b;
        @Column("\"qdup\"")
        private String c;
        @Column("\"qdup\"")
        private String d;
        @Transient
        @Column("only_transient")
        private String t1;
        @Transient
        @Column("dup")
        private String t2;

        public String getA() {
            return a;
        }

        public void setA(final String a) {
            this.a = a;
        }

        public String getB() {
            return b;
        }

        public void setB(final String b) {
            this.b = b;
        }

        public String getC() {
            return c;
        }

        public void setC(final String c) {
            this.c = c;
        }

        public String getD() {
            return d;
        }

        public void setD(final String d) {
            this.d = d;
        }

        public String getT1() {
            return t1;
        }

        public void setT1(final String t1) {
            this.t1 = t1;
        }

        public String getT2() {
            return t2;
        }

        public void setT2(final String t2) {
            this.t2 = t2;
        }
    }

    public record ExactDuplicateAndUpperAlias(@Column("upc") String a, @Column("upc") String b, @Column("UPC") String c) {
    }

    public record QuotedLowerAndField(@Column("\"upc\"") String a, String upc) {
    }

    public record QuotedLowerAndUnquotedUpper(@Column("\"upc\"") String a, @Column("UPC") String b, @Column("other") String c) {
    }

    public static class UpperAndTransientField {
        @Column("UPC")
        private String a;
        @Transient
        private String upc;

        public String getA() {
            return a;
        }

        public void setA(final String a) {
            this.a = a;
        }

        public String getUpc() {
            return upc;
        }

        public void setUpc(final String upc) {
            this.upc = upc;
        }
    }

    public record QuotedSnakeField(@Column("\"first_name\"") String a, String first_name) {
    }

    public record DoubleUnderscoreBean(String a__b, String ab) {
    }

    public record ConditionalCollisionPropName(@Column("UPC") String a, @Column("upc") String upc) {
    }

    public record UserIdAndUserid(String userId, String userid) {
    }

    public record ConflictingRecord(boolean active, boolean isActive) {
    }

    public record DuplicateAndSnakeCollision(@Column("dup") String a, @Column("dup") String b, @Column("UPC") String c, String upc) {
    }

    public record TwoUnannotatedFolded(String upc, String UPC) {
    }

    public record QuotedAndDuplicateUpper(@Column("\"upc\"") String a, @Column("UPC") String b, @Column("UPC") String c) {
    }

    public static class TransientSnakeAndRenamedAlt {
        @Transient
        private String first_name;
        private String label;

        public String getFirst_name() {
            return first_name;
        }

        public void setFirst_name(final String first_name) {
            this.first_name = first_name;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    public record RenamedCompanionBean(@Column("\"firstName\"") String q, @Column("first_name") String firstName, String first_name) {
    }

    public record PlainSimpleBean(String a) {
    }
}
