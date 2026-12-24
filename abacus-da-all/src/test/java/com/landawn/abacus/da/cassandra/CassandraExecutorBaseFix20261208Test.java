/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.Tuple;

/**
 * {@code CassandraExecutorBase.registerKeys} stores the registered property's own name, whatever spelling it is given, so
 * that every statement built from the registered keys names the key column as the SELECT and INSERT column lists name that
 * property (its {@code @Column} name, or the naming policy applied to the property name). It stored the name derived from
 * the getter method, which is another spelling when the backing field is not spelled as the getter is ({@code userID} with
 * {@code getUserId()}): the conditions then named a column the property does not have.
 */
@SuppressWarnings("deprecation")
public class CassandraExecutorBaseFix20261208Test extends CassandraExecutorBaseTestSupport {

    private static final List<NamingPolicy> NAMING_POLICIES = List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE);

    /** Field spelled as its getter is. */
    public static class PlainRow {
        @Column("uid")
        private String userId;
        private String label;

        public String getUserId() {
            return userId;
        }

        public void setUserId(final String userId) {
            this.userId = userId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    /** Acronym field spelled as its getter is, with a column name of its own. */
    public static class AcronymColumnRow {
        @Column("link")
        private String URL; //NOSONAR
        private String label;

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
    }

    /** Fields spelled as their getters are: the properties are {@code URL} and {@code ID}. */
    public static class AcronymKeyRow {
        private String URL; //NOSONAR
        private String ID; //NOSONAR
        private String label;

        public String getURL() {
            return URL;
        }

        public void setURL(final String url) {
            URL = url;
        }

        public String getID() {
            return ID;
        }

        public void setID(final String id) {
            ID = id;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    /** The property is {@code userID} (the field, column {@code uid}); its getter {@code getUserId()} derives the name {@code userId}. */
    public static class MismatchedColumnRow {
        @Column("uid")
        private String userID; //NOSONAR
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

    /** As {@link MismatchedColumnRow}, without a column name: the column is the naming policy's rendering of {@code userID}. */
    public static class MismatchedGetterRow {
        private String userID; //NOSONAR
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

    /** As {@link MismatchedColumnRow}, the key declared by {@code @Id} instead of {@code registerKeys}. */
    public static class MismatchedIdRow {
        @Id
        @Column("uid")
        private String userID; //NOSONAR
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

    /** The property is {@code Url} (the field, column {@code link}); its getter {@code getURL()} derives the name {@code url}. */
    public static class UrlFieldRow {
        @Column("link")
        private String Url; //NOSONAR
        private String label;

        public String getURL() {
            return Url;
        }

        public void setURL(final String url) {
            Url = url;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    /** A field-only {@code isActive} beside the getter-backed {@code active}, whose getter answers the name {@code isActive} too. */
    public static class PrefixedRow {
        private String active;
        @Column("act_flag")
        public String isActive; //NOSONAR
        private String label;

        public String getActive() {
            return active;
        }

        public void setActive(final String active) {
            this.active = active;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    /** A field-only {@code userId} beside the getter-backed {@code userID} whose getter {@code getUserId()} derives {@code userId}. */
    public static class SiblingRow {
        @Column("fld")
        public String userId; //NOSONAR
        @Column("gtr")
        private Integer userID; //NOSONAR
        private String label;

        public Integer getUserId() {
            return userID;
        }

        public void setUserId(final Integer userId) {
            userID = userId;
        }

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }
    }

    /** A field-only property that also answers an {@code @JsonXmlField} name. */
    public static class AliasedRow {
        @JsonXmlField(name = "theCode")
        @Column("cd")
        public String code; //NOSONAR
        public String label; //NOSONAR
    }

    public record RecordRow(@Column("rid") String recId, String label) {
    }

    /** A Map entity: its accessor {@code getURL()} has no backing field, so the property (and the key) is {@code url}. */
    @Entity
    @Table("map_key_rows")
    public static class MapKeyRow extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public String getURL() {
            return (String) get("URL");
        }

        public void setURL(final String url) {
            put("URL", url);
        }
    }

    /** A composite key of a mismatched-getter property and a plain one, both with column names of their own. */
    public static class CompositeRow {
        @Column("tid")
        private String tenantId;
        @Column("uid")
        private String userID; //NOSONAR
        private String label;

        public String getTenantId() {
            return tenantId;
        }

        public void setTenantId(final String tenantId) {
            this.tenantId = tenantId;
        }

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

    private static void seedKeys(final Class<?> entityClass, final String... keyNames) {
        CassandraExecutorBase.entityKeyNamesMap.put(entityClass, Tuple.of(ImmutableList.copyOf(List.of(keyNames)), ImmutableSet.copyOf(List.of(keyNames))));
    }

    private static final Pattern INSERT = Pattern.compile("INSERT INTO \\S+ \\((.+)\\) VALUES \\((.+)\\)");

    /** The column the INSERT column list of {@code entity} gives the value bound to the marker {@code :markerName}. */
    private static String insertColumn(final TestCassandraExecutor executor, final Object entity, final String markerName) {
        final String cql = executor.exposedPrepareInsert(entity).query();
        final Matcher matcher = INSERT.matcher(cql);
        assertTrue(matcher.matches(), cql);

        final List<String> columns = Arrays.asList(matcher.group(1).split(", "));
        final List<String> markers = Arrays.asList(matcher.group(2).split(", "));
        final int index = markers.indexOf(":" + markerName);
        assertTrue(index >= 0 && columns.size() == markers.size(), cql);

        return columns.get(index);
    }

    /** The column the SELECT column list of {@code entityClass} gives the property {@code propName}. */
    private static String selectColumn(final TestCassandraExecutor executor, final Class<?> entityClass, final String propName) {
        final String cql = executor.exposedPrepareQuery(entityClass, null, null, 0).query();
        final Matcher matcher = Pattern.compile("(?:SELECT |, )(\\S+) AS \"" + Pattern.quote(propName) + "\"").matcher(cql);
        assertTrue(matcher.find(), cql);

        return matcher.group(1);
    }

    /** The columns the WHERE clause of {@code cql} compares, in order. */
    private static List<String> whereColumns(final String cql) {
        final int where = cql.indexOf(" WHERE ");
        assertTrue(where >= 0, cql);

        final List<String> columns = new ArrayList<>();

        for (final String relation : cql.substring(where + 7).replaceFirst(" LIMIT \\d+$", "").split(" AND ")) {
            columns.add(relation.substring(0, relation.indexOf(' ')));
        }

        return columns;
    }

    private static Map<String, Object> row(final String keyName, final Object keyValue) {
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("label", "L");
        row.put(keyName, keyValue);

        return row;
    }

    /**
     * Registers {@code spelling} as the key of the class of {@code entity} (or leaves the key to {@code @Id} when it is
     * {@code null}) and checks, under each naming policy, that the stored key name is the property name {@code keyProp} and
     * that every statement built from it names the column the INSERT (and SELECT) column lists give that property, and
     * binds {@code keyValue}; a Map row of a batch update may name the key by any of {@code rowKeySpellings}.
     *
     * @param markerName the bind marker of the key in the INSERT statement of {@code entity} (the property name; for a
     *        Map entity the entry name)
     * @param expectedColumn the column in every naming policy, or {@code null} if it depends on the policy
     */
    private static void assertKeyColumnInEveryStatement(final Object entity, final String spelling, final String keyProp, final String markerName,
            final Object keyValue, final String expectedColumn, final String... rowKeySpellings) {
        final Class<?> cls = entity.getClass();

        try {
            if (spelling != null) {
                CassandraExecutorBase.registerKeys(cls, List.of(spelling));
            }

            assertEquals(List.of(keyProp), CassandraExecutorBase.getKeyNames(cls), () -> cls.getSimpleName() + " registered as " + spelling);
            assertEquals(Set.of(keyProp), CassandraExecutorBase.getKeyNameSet(cls));
            assertSame(CassandraExecutorBase.getKeyNames(cls), CassandraExecutorBase.canonicalKeyPropNames(cls));
            assertTrue(ParserUtil.getBeanInfo(cls).propNameList.contains(keyProp), () -> ParserUtil.getBeanInfo(cls).propNameList.toString());

            for (final NamingPolicy namingPolicy : NAMING_POLICIES) {
                final TestCassandraExecutor executor = new TestCassandraExecutor(namingPolicy);
                final String label = cls.getSimpleName() + " registered as " + spelling + " under " + namingPolicy;
                final String column = insertColumn(executor, entity, markerName);

                if (expectedColumn != null) {
                    assertEquals(expectedColumn, column, label);
                }

                if (!(entity instanceof Map)) {
                    assertEquals(column, selectColumn(executor, cls, keyProp), label);
                }

                final Condition byEntity = CassandraExecutorBase.entityToCondition(entity);
                final Condition byId = CassandraExecutorBase.idsToCondition(cls, keyValue);
                assertEquals(Filters.eq(keyProp, keyValue), byEntity, label);
                assertEquals(byEntity, byId, label);

                for (final Condition condition : List.of(byEntity, byId)) {
                    final SP select = executor.exposedPrepareQuery(cls, null, condition, 1);
                    assertEquals(List.of(column), whereColumns(select.query()), () -> label + ": " + select.query());
                    assertEquals(List.of(keyValue), select.parameters(), label);

                    // exists(...) selects the key columns themselves.
                    final SP exists = executor.exposedPrepareQuery(cls, CassandraExecutorBase.getKeyNames(cls), condition, 1);
                    assertTrue(exists.query().startsWith("SELECT " + column + " "), () -> label + ": " + exists.query());
                    assertEquals(List.of(column), whereColumns(exists.query()), () -> label + ": " + exists.query());

                    final SP delete = executor.exposedPrepareDelete(cls, null, condition);
                    assertEquals(List.of(column), whereColumns(delete.query()), () -> label + ": " + delete.query());
                    assertEquals(List.of(keyValue), delete.parameters(), label);
                }

                final SP in = executor.exposedPrepareQuery(cls, null, CassandraExecutorBase.entityToCondition(cls, List.of(entity)), 0);
                assertEquals(List.of(column), whereColumns(in.query()), () -> label + ": " + in.query());
                assertEquals(List.of(keyValue), in.parameters(), label);

                final SP update = executor.exposedPrepareUpdate(entity, CassandraExecutorBase.defaultUpdatePropNamesOf(entity, NamingPolicy.SNAKE_CASE));
                assertEquals(List.of(column), whereColumns(update.query()), () -> label + ": " + update.query());
                assertFalse(update.query().substring(0, update.query().indexOf(" WHERE ")).contains(" " + column + " = "), update.query());
                assertEquals(keyValue, update.parameters().get(update.parameters().size() - 1), label);

                for (final String rowKey : rowKeySpellings) {
                    final SP batchRow = executor.prepareBatchMapUpdate(cls, row(rowKey, keyValue));
                    assertEquals(List.of(column), whereColumns(batchRow.query()), () -> label + ", row key " + rowKey + ": " + batchRow.query());
                    assertFalse(batchRow.query().substring(0, batchRow.query().indexOf(" WHERE ")).contains(" " + column + " = "), batchRow.query());
                    assertEquals(List.of("L", keyValue), batchRow.parameters(), label + ", row key " + rowKey);

                    // The same spelling is a key for a keyed update too: it may not be set.
                    assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(cls, Map.of(rowKey, "x"), Filters.eq("label", "q")),
                            label + ", row key " + rowKey);
                }

                assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdate(cls, Map.of("label", "L")), label);
            }
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(cls);
        }
    }

    private static MismatchedColumnRow mismatchedColumnRow() {
        final MismatchedColumnRow row = new MismatchedColumnRow();
        row.setUserId("k");
        row.setLabel("L");

        return row;
    }

    /** RED before the fix: the key was stored as {@code userId} and every condition named {@code user_id}/{@code USER_ID}/{@code userId}. */
    @Test
    public void keyOfAGetterSpelledDifferentlyFromItsFieldNamesThePropertysColumn() {
        for (final String spelling : List.of("userID", "userId", "userid", "getUserId")) {
            assertKeyColumnInEveryStatement(mismatchedColumnRow(), spelling, "userID", "userID", "k", "uid", "userID", "userId", "user_id");
        }

        final MismatchedGetterRow noColumn = new MismatchedGetterRow();
        noColumn.setUserId("k");
        noColumn.setLabel("L");

        for (final String spelling : List.of("userID", "userId")) {
            assertKeyColumnInEveryStatement(noColumn, spelling, "userID", "userID", "k", null, "userID", "userId", "user_id");
        }

        final UrlFieldRow urlField = new UrlFieldRow();
        urlField.setURL("k");
        urlField.setLabel("L");

        for (final String spelling : List.of("Url", "url", "URL")) {
            assertKeyColumnInEveryStatement(urlField, spelling, "Url", "Url", "k", "link", "Url", "url", "URL");
        }
    }

    /** Guards: the shapes whose registered key was the property name already name the property's column as before. */
    @Test
    public void keyOfEveryOtherPropertyShapeNamesThePropertysColumn() {
        final PlainRow plain = new PlainRow();
        plain.setUserId("k");
        plain.setLabel("L");

        for (final String spelling : List.of("userId", "userid", "getUserId")) {
            assertKeyColumnInEveryStatement(plain, spelling, "userId", "userId", "k", "uid", "userId", "userid", "user_id");
        }

        final AcronymColumnRow acronym = new AcronymColumnRow();
        acronym.setURL("k");
        acronym.setLabel("L");

        for (final String spelling : List.of("URL", "url")) {
            assertKeyColumnInEveryStatement(acronym, spelling, "URL", "URL", "k", "link", "URL", "url");
        }

        // A field-only property beside a getter-backed one that answers its name through a prefix.
        final PrefixedRow prefixed = new PrefixedRow();
        prefixed.isActive = "k";
        prefixed.setActive("other");
        prefixed.setLabel("L");
        assertKeyColumnInEveryStatement(prefixed, "isActive", "isActive", "isActive", "k", "act_flag", "isActive");
        assertKeyColumnInEveryStatement(prefixed, "active", "active", "active", "other", null, "active");

        // A field-only property beside a getter-backed one whose getter derives the field-only property's name.
        final SiblingRow sibling = new SiblingRow();
        sibling.userId = "k";
        sibling.setUserId(7);
        sibling.setLabel("L");
        assertKeyColumnInEveryStatement(sibling, "userID", "userID", "userID", 7, "gtr", "userID");
        assertKeyColumnInEveryStatement(sibling, "userId", "userId", "userId", "k", "fld", "userId");

        final AliasedRow aliased = new AliasedRow();
        aliased.code = "k";
        aliased.label = "L";

        for (final String spelling : List.of("code", "theCode")) {
            assertKeyColumnInEveryStatement(aliased, spelling, "code", "code", "k", "cd", "code", "theCode");
        }

        assertKeyColumnInEveryStatement(new RecordRow("k", "L"), "recId", "recId", "recId", "k", "rid", "recId", "rec_id");

        final MapKeyRow mapRow = new MapKeyRow();
        mapRow.put("label", "L");
        mapRow.setURL("k");
        assertKeyColumnInEveryStatement(mapRow, "URL", "url", "URL", "k", null, "URL", "url");

        // An @Id key is the property name as well.
        final MismatchedIdRow annotated = new MismatchedIdRow();
        annotated.setUserId("k");
        annotated.setLabel("L");
        assertKeyColumnInEveryStatement(annotated, null, "userID", "userID", "k", "uid", "userID", "userId", "user_id");
    }

    /** RED before the fix: {@code WHERE user_id = ... AND tid = ...} for the columns {@code uid} and {@code tid}. */
    @Test
    public void compositeKeyNamesEachPropertysColumnInRegistrationOrder() {
        try {
            CassandraExecutorBase.registerKeys(CompositeRow.class, List.of("userId", "tenant_id"));
            assertEquals(List.of("userID", "tenantId"), CassandraExecutorBase.getKeyNames(CompositeRow.class));

            final CompositeRow entity = new CompositeRow();
            entity.setUserId("u1");
            entity.setTenantId("t1");
            entity.setLabel("L");

            final Condition byEntity = CassandraExecutorBase.entityToCondition(entity);
            assertEquals(Filters.and(Filters.eq("userID", "u1"), Filters.eq("tenantId", "t1")), byEntity);
            assertEquals(byEntity, CassandraExecutorBase.idsToCondition(CompositeRow.class, "u1", "t1"));
            assertEquals(byEntity, CassandraExecutorBase.idsToCondition(CompositeRow.class, Map.of("tenant_id", "t1", "userId", "u1")));
            assertEquals(byEntity, CassandraExecutorBase.idsToCondition(CompositeRow.class, Map.of("tid", "t1", "uid", "u1")));

            for (final NamingPolicy namingPolicy : NAMING_POLICIES) {
                final TestCassandraExecutor executor = new TestCassandraExecutor(namingPolicy);

                final SP select = executor.exposedPrepareQuery(CompositeRow.class, null, byEntity, 1);
                assertEquals(List.of("uid", "tid"), whereColumns(select.query()), select.query());
                assertEquals(List.of("u1", "t1"), select.parameters());

                final SP update = executor.exposedPrepareUpdate(entity, CassandraExecutorBase.defaultUpdatePropNames(CompositeRow.class));
                assertEquals(List.of("uid", "tid"), whereColumns(update.query()), update.query());
                assertEquals(List.of("L", "u1", "t1"), update.parameters());

                final Map<String, Object> row = new LinkedHashMap<>();
                row.put("tenantId", "t2");
                row.put("label", "L2");
                row.put("userId", "u2");

                final SP batchRow = executor.prepareBatchMapUpdate(CompositeRow.class, row);
                assertEquals(List.of("uid", "tid"), whereColumns(batchRow.query()), batchRow.query());
                assertEquals(List.of("L2", "u2", "t2"), batchRow.parameters());
            }
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(CompositeRow.class);
        }
    }

    /** RED before the fix: the public methods ran {@code ... WHERE user_id = :userId}, and {@code exists} selected {@code user_id}. */
    @Test
    public void publicKeyMethodsRunStatementsNamingThePropertysColumn() {
        try {
            CassandraExecutorBase.registerKeys(MismatchedColumnRow.class, List.of("userId"));

            final RecordingExecutor recording = new RecordingExecutor();
            final MismatchedColumnRow entity = mismatchedColumnRow();

            recording.exists(MismatchedColumnRow.class, "k");
            recording.update(entity);
            recording.delete(entity);
            recording.delete(MismatchedColumnRow.class, "k");
            recording.delete(MismatchedColumnRow.class, List.of("label"), "k");

            assertEquals(List.of("SELECT uid AS \"userID\" FROM mismatched_column_row WHERE uid = :userID LIMIT 1 [k]",
                    "UPDATE mismatched_column_row SET label = :label WHERE uid = :userID [L, k]", "DELETE FROM mismatched_column_row WHERE uid = :userID [k]",
                    "DELETE FROM mismatched_column_row WHERE uid = :userID [k]", "DELETE label FROM mismatched_column_row WHERE uid = :userID [k]"),
                    recording.recorded);
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(MismatchedColumnRow.class);
        }
    }

    @Test
    public void registerKeysStoresThePropertyNamesOfAcronymGettersOverFieldsOfTheSameSpelling() {
        try {
            for (final List<String> spelling : List.of(List.of("URL", "ID"), List.of("url", "id"), List.of("Url", "Id"))) {
                CassandraExecutorBase.registerKeys(AcronymKeyRow.class, spelling);

                final List<String> keyNames = CassandraExecutorBase.getKeyNames(AcronymKeyRow.class);
                assertEquals(List.of("URL", "ID"), keyNames, spelling::toString);
                assertEquals(Set.of("URL", "ID"), CassandraExecutorBase.getKeyNameSet(AcronymKeyRow.class), spelling::toString);
                // The stored names are the property names, so there is no other spelling to add.
                assertSame(keyNames, CassandraExecutorBase.canonicalKeyPropNames(AcronymKeyRow.class), spelling::toString);
                assertSame(CassandraExecutorBase.getKeyNameSet(AcronymKeyRow.class), CassandraExecutorBase.canonicalKeyPropNameSet(AcronymKeyRow.class));
            }

            final AcronymKeyRow row = new AcronymKeyRow();
            row.setURL("u1");
            row.setID("i1");
            row.setLabel("l1");

            assertEquals(Filters.and(Filters.eq("URL", "u1"), Filters.eq("ID", "i1")), CassandraExecutorBase.entityToCondition(row));
            assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNames(AcronymKeyRow.class)));

            final SP update = executor.prepareUpdate(row, CassandraExecutorBase.defaultUpdatePropNames(AcronymKeyRow.class));
            assertEquals("UPDATE acronym_key_row SET label = :label WHERE url = :URL AND id = :ID", update.query());
            assertEquals(List.of("l1", "u1", "i1"), update.parameters());

            for (final List<String> rowKeys : List.of(List.of("URL", "ID"), List.of("url", "id"))) {
                final Map<String, Object> props = new LinkedHashMap<>();
                props.put(rowKeys.get(0), "u2");
                props.put(rowKeys.get(1), "i2");
                props.put("label", "l2");

                final SP batchRow = executor.prepareBatchMapUpdate(AcronymKeyRow.class, props);
                assertEquals("UPDATE acronym_key_row SET label = :label WHERE url = :URL AND id = :ID", batchRow.query(), rowKeys::toString);
                assertEquals(List.of("l2", "u2", "i2"), batchRow.parameters(), rowKeys::toString);
            }

            assertThrows(IllegalArgumentException.class, () -> executor.prepareUpdate(AcronymKeyRow.class, Map.of("URL", "x"), Filters.eq("label", "q")));
            assertThrows(IllegalArgumentException.class, () -> executor.prepareUpdate(AcronymKeyRow.class, Map.of("id", "x"), Filters.eq("label", "q")));
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(AcronymKeyRow.class);
        }
    }

    /**
     * A key name of another spelling than its property can still be put into the (protected) key registry directly;
     * {@code registerKeys} no longer stores one. Such a key name is expanded by the property name for the key checks, so both
     * spellings are that key in the SET exclusion, the key check of an update and the rows of a batch update. (The spellings
     * used here name the property's column under the naming policy, since a condition names the column by the key name.)
     */
    @Test
    public void aKeyNameOfAnotherSpellingThanItsPropertyIsThatKeyInEveryStatement() throws Exception {
        try {
            assertEquals("userId", Beans.getPropNameByMethod(MismatchedGetterRow.class.getMethod("getUserId")));
            assertEquals("userID", ParserUtil.getBeanInfo(MismatchedGetterRow.class).getPropInfo("userId").name);

            for (final String keyName : List.of("userId", "UserId", "user_id")) {
                seedKeys(MismatchedGetterRow.class, keyName);

                final List<String> keyNames = CassandraExecutorBase.getKeyNames(MismatchedGetterRow.class);
                final List<String> canonical = CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterRow.class);
                assertEquals(List.of(keyName), keyNames);
                // An expanded copy, cached for the registry entry it was computed from.
                assertEquals(List.of(keyName, "userID"), canonical);
                assertNotSame(keyNames, canonical);
                assertSame(canonical, CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterRow.class));
                assertEquals(Set.of(keyName, "userID"), CassandraExecutorBase.canonicalKeyPropNameSet(MismatchedGetterRow.class));
                assertKeyIsOneKeyInEveryStatement(keyName);
            }

            // Registered through registerKeys: the property name itself, nothing to expand, and still one key in every spelling.
            CassandraExecutorBase.registerKeys(MismatchedGetterRow.class, List.of("userId"));
            assertEquals(List.of("userID"), CassandraExecutorBase.getKeyNames(MismatchedGetterRow.class));
            assertSame(CassandraExecutorBase.getKeyNames(MismatchedGetterRow.class), CassandraExecutorBase.canonicalKeyPropNames(MismatchedGetterRow.class));
            assertKeyIsOneKeyInEveryStatement("userID");
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(MismatchedGetterRow.class);
        }
    }

    private void assertKeyIsOneKeyInEveryStatement(final String keyName) {
        final MismatchedGetterRow row = new MismatchedGetterRow();
        row.setUserId("u1");
        row.setLabel("l1");

        assertEquals(Filters.eq(keyName, "u1"), CassandraExecutorBase.entityToCondition(row), keyName);
        assertEquals(List.of("label"), List.copyOf(CassandraExecutorBase.defaultUpdatePropNames(MismatchedGetterRow.class)), keyName);

        final SP update = executor.prepareUpdate(row, CassandraExecutorBase.defaultUpdatePropNames(MismatchedGetterRow.class));
        assertTrue(update.query().startsWith("UPDATE mismatched_getter_row SET label = :label WHERE user_id = "), update.query());
        assertEquals(List.of("l1", "u1"), update.parameters(), keyName);

        // Neither spelling may be set, and a batch row may name the key by either.
        for (final String spelling : List.of("userID", "userId", "user_id", keyName)) {
            assertThrows(IllegalArgumentException.class,
                    () -> executor.prepareUpdate(MismatchedGetterRow.class, Map.of(spelling, "x"), Filters.eq("label", "q")), keyName + "/" + spelling);
            assertThrows(IllegalArgumentException.class, () -> executor.prepareUpdate(row, List.of(spelling)), keyName + "/" + spelling);

            final Map<String, Object> props = new LinkedHashMap<>();
            props.put(spelling, "u2");
            props.put("label", "l2");

            final SP batchRow = executor.prepareBatchMapUpdate(MismatchedGetterRow.class, props);
            assertTrue(batchRow.query().startsWith("UPDATE mismatched_getter_row SET label = :label WHERE user_id = "), batchRow.query());
            assertEquals(List.of("l2", "u2"), batchRow.parameters(), keyName + "/" + spelling);
        }

        final Map<String, Object> noKeyRow = Map.of("label", "l3");
        assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdate(MismatchedGetterRow.class, noKeyRow), keyName);
    }
}
