package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.AbstractCollection;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.NamingPolicy;
import com.landawn.abacus.util.OperationType;
import com.landawn.abacus.util.stream.Stream;

public class CassandraExecutorBaseStatementTest extends CassandraExecutorBaseTestSupport {

    @Table(name = "items")
    public record Swapped(@Id @Column(name = "label") Long id, @Column(name = "id") String label, String note) {
    }

    @Table(name = "items")
    public record Folded(@Id @Column(name = "UPC") Long id, @Column(name = "upc") String label, String note) {
    }

    @Table(name = "items")
    public record Quoted(@Id @Column(name = "\"UPC\"") Long id, @Column(name = "upc") String label, String note) {
    }

    @Table(name = "items")
    public record Implicit(@Id String userId, @Column(name = "other") String user_id) {
    }

    @Table(name = "items")
    public record ImplicitCamel(@Id String userId, @Column(name = "other") String userid) {
    }

    @Table(name = "items")
    public record Ordinary(@Id String id, String displayName) {
    }

    @Table(name = "items")
    public record QuotedKey(@Id @Column(name = "\"id\"") String user, String displayName) {
    }

    @Table(name = "items")
    public record QuotedSibling(@Id @Column(name = "\"firstName\"") String code, String firstName) {
    }

    @Test
    void aQuotedColumnMatchingAnotherJavaNameKeepsItsPhysicalAndMarkerMeanings() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final QuotedSibling row = new QuotedSibling("key", "display");
        assertEquals("SELECT \"firstName\" AS \"code\", first_name FROM items WHERE \"firstName\" = :code",
                current.exposedPrepareQuery(QuotedSibling.class, null, Filters.eq("code", "key"), 0).query());
        assertEquals("SELECT first_name FROM items", CqlBuilder.Dsl.PSC.select("firstName").from(QuotedSibling.class).build().query());
        assertEquals("SELECT first_name AS \"chosen\" FROM items",
                CqlBuilder.Dsl.PSC.select(Map.of("firstName", "chosen")).from(QuotedSibling.class).build().query());
        final SP insert = current.exposedPrepareInsert(row);
        assertEquals("INSERT INTO items (\"firstName\", first_name) VALUES (:code, :firstName)", insert.query());
        assertEquals(List.of("key", "display"), insert.parameters());
        assertEquals("SELECT \"firstName\" AS \"code\", FIRST_NAME FROM items", CqlBuilder.Dsl.PAC.selectFrom(QuotedSibling.class).build().query());
        assertEquals("SELECT \"firstName\" AS \"code\", firstName FROM items", CqlBuilder.Dsl.PLC.selectFrom(QuotedSibling.class).build().query());
    }

    @Test
    void aRenamedFieldCannotHideTheKeyAtItsImplicitStorageName() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final Implicit expected = new Implicit("key", "value");
        final List<String> names = List.of("user_id", "other");
        final List<String> data = List.of("key", "value");
        final Implicit decoded = CassandraExecutorBase.readEntity(data, Implicit.class, 2, names::get, (property, row, index) -> row.get(index));
        assertEquals(expected, decoded);
        assertEquals(data, List.of(CassandraExecutorBase.namedParameterValues(expected, 2, false, names::get)));
        assertEquals(List.of("value", "key"), List.of(CassandraExecutorBase.namedParameterValues(expected, 2, true, List.of("user_id", "userId")::get)));
        assertEquals("SELECT user_id AS \"userId\", other FROM items WHERE user_id = :userId",
                current.exposedPrepareQuery(Implicit.class, null, Filters.eq("userId", "key"), 0).query());
    }

    @Test
    void unquotedCamelCaseColumnsFoldToLowercaseWithoutChangingNamedMarkerBindings() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.CAMEL_CASE);
        final ImplicitCamel expected = new ImplicitCamel("key", "value");
        final List<String> columns = List.of("userid", "other");
        final List<String> data = List.of("key", "value");
        assertEquals(expected, CassandraExecutorBase.readEntity(data, ImplicitCamel.class, 2, columns::get, (property, row, index) -> row.get(index)));
        assertEquals(data, List.of(CassandraExecutorBase.namedParameterValues(expected, 2, false, columns::get)));
        assertEquals(List.of("value", "key"), List.of(CassandraExecutorBase.namedParameterValues(expected, 2, true, List.of("userid", "userId")::get)));
        assertEquals("SELECT userId AS \"userId\", other FROM items WHERE userId = :userId",
                current.exposedPrepareQuery(ImplicitCamel.class, null, Filters.eq("userId", "key"), 0).query());
        final SP insert = current.exposedPrepareInsert(expected);
        assertEquals("INSERT INTO items (userId, other) VALUES (:userId, :userid)", insert.query());
        assertEquals(data, insert.parameters());
    }

    @Test
    void quotingCannotTurnAPrimaryKeyIntoAnAssignment() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final var key = Filters.eq("id", "old");
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(Ordinary.class, Map.of("\"id\"", "new"), key));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareDelete(Ordinary.class, List.of("\"id\""), key));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(QuotedKey.class, Map.of("id", "new"), Filters.eq("user", "old")));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareDelete(QuotedKey.class, List.of("ID"), Filters.eq("user", "old")));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(Swapped.class, Map.of("LABEL", 8), Filters.eq("id", 7)));

        // A quoted capitalized identifier really is a separate column.
        assertTrue(current.exposedPrepareUpdate(Ordinary.class, Map.of("\"ID\"", "new"), key).query().startsWith("UPDATE items SET \"ID\" = "));
    }

    @Test
    void differentSpellingsCannotAssignTheSameStorageColumnTwice() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final var key = Filters.eq("id", "old");
        final Map<String, Object> props = Map.of("displayName", "a", "\"display_name\"", "b");
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareInsert(Ordinary.class, props));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(Ordinary.class, props, key));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareDelete(Ordinary.class, List.of("displayName", "display_name"), key));
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.PSC.insert(List.of("displayName", "display_name")).into(Ordinary.class).build());
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.PSC.update(Folded.class).set(Map.of("id", 8L, "label", "new")).where(key).build());
    }

    @Test
    void repeatedGeneratedAssignmentsSharePhysicalColumnChecks() {
        final CqlBuilder.Dsl psc = CqlBuilder.Dsl.PSC;
        final CqlBuilder update = psc.update(Ordinary.class).set("displayName", "first");
        assertThrows(IllegalArgumentException.class, () -> update.set("display_name"));
        assertThrows(IllegalArgumentException.class, () -> update.set(Map.of("\"display_name\"", "last")));
        assertThrows(IllegalArgumentException.class, () -> update.set(new Ordinary("id", "last")));
        final SP statement = update.set("\"DISPLAY_NAME\"", "different").where(Filters.eq("id", "key")).build();
        assertEquals("UPDATE items SET display_name = ?, \"DISPLAY_NAME\" = ? WHERE id = ?", statement.query());
        assertEquals(List.of("first", "different", "key"), statement.parameters());
    }

    @Test
    void aFailedSetDoesNotReserveAnyOfItsAssignments() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update("items").set("firstName");
        assertThrows(IllegalArgumentException.class, () -> update.set(List.of("lastName", "first_name")));
        assertThrows(IllegalArgumentException.class, () -> update.set(List.of("lastName", "invalid -- comment")));
        update.set("lastName").set("nickName");
        assertThrows(IllegalArgumentException.class, () -> update.set((Object) "nick_name", null));
        assertEquals("UPDATE items SET first_name = ?, last_name = ?, nick_name = ?", update.build().query());
    }

    public static class ReentrantBean {
        private Runnable onRead;

        public String getName() {
            onRead.run();
            return "outer";
        }

        public void setName(final String name) {
            // The CQL builder inspects this bean's readable properties only.
        }
    }

    @Test
    void aGetterCannotModifyItsOwnSetListDuringRendering() {
        final var update = CqlBuilder.Dsl.PSC.update("items").set("firstName", "first");
        final var bean = new ReentrantBean();
        bean.onRead = () -> update.set("added", "nested");
        assertThrows(IllegalStateException.class, () -> update.set(bean));
        final SP result = update.set("added", "recovered").build();
        assertEquals("UPDATE items SET first_name = ?, added = ?", result.query());
        assertEquals(List.of("first", "recovered"), result.parameters());
    }

    @ParameterizedTest
    @ValueSource(strings = { "\u00a0", "\u2007", "\u202f", "\u2003", "\u3000", " \t\u00a0" })
    void columnChecksUseTheSamePaddingRulesAsTheRenderer(final String pad) {
        final var dsl = CqlBuilder.Dsl.PSC;
        final String id = pad + "id" + pad;
        final CqlBuilder update = dsl.update(Account.class).set("label", "first");
        assertThrows(IllegalArgumentException.class, () -> update.set(id, 8));
        assertThrows(IllegalArgumentException.class, () -> update.set(pad + "label" + pad, "second"));
        final SP result = update.where(Filters.eq("id", 7)).build();
        assertEquals("UPDATE items SET full_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of("first", 7), result.parameters());
        assertThrows(IllegalArgumentException.class, () -> dsl.delete(id).from(Account.class).build());
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(List.of(id, "\"user_id\"")).into(Account.class).build());
        assertEquals("SELECT label FROM items", dsl.select(id).from(Swapped.class).build().query());

        // Padding inside the quotes belongs to the identifier.
        final String quoted = "\"" + pad + "id" + pad + "\"";
        assertEquals("UPDATE items SET " + quoted + " = ?", dsl.update(Ordinary.class).set(quoted).build().query());
    }

    @ParameterizedTest
    @ValueSource(classes = { String.class, Object.class, Map.class })
    void nonBeanTargetsUseOnlyTheNamingPolicy(final Class<?> type) {
        final var dsl = CqlBuilder.Dsl.PSC;
        final CqlBuilder update = dsl.update("t", type).set("columnName", 42);
        assertThrows(IllegalArgumentException.class, () -> update.set("\"column_name\""));
        final SP result = update.set("otherName").where(Filters.eq("userId", 7)).build();
        assertEquals("UPDATE t SET column_name = ?, other_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of(42, 7), result.parameters());
        assertEquals("UPDATE t SET column_name = ?, other_name = ?", dsl.update("t", type).set(List.of("columnName", "otherName")).build().query());
    }

    @Test
    void nestedCallsDuringSnapshottingAlsoLeaveTheBuilderUntouched() {
        final var update = CqlBuilder.Dsl.PSC.update(Account.class).set("note", 9);
        final Map<String, Object> values = new AbstractMap<>() {
            @Override
            public Set<Entry<String, Object>> entrySet() {
                update.usingTimestamp(123);
                return Set.of(Map.entry("label", "lost"));
            }
        };
        final Set<String> exclusions = new TreeSet<>((left, right) -> {
            if (!left.equals(right)) {
                update.build();
            }
            return left.compareTo(right);
        });
        exclusions.add("note");

        assertThrows(IllegalStateException.class, () -> update.set(values));
        assertThrows(IllegalStateException.class, () -> update.set(Account.class, exclusions));
        assertThrows(IllegalStateException.class, () -> update.set(Map.of("label", "lost"), exclusions));
        final SP result = update.usingTimestamp(456).set("label", "ok").build();
        assertEquals("UPDATE items USING TIMESTAMP 456000 SET note = ?, full_name = ?", result.query());
        assertEquals(List.of(9, "ok"), result.parameters());
    }

    @Test
    void singleAssignmentsStillUseCollectionHooksOnCustomBuilders() {
        class CustomBuilder extends CqlBuilder {
            boolean usedColumns;
            boolean usedMap;

            CustomBuilder() {
                super(null);
                _tableName = "items";
                _op = OperationType.UPDATE;
            }

            @Override
            public CqlBuilder set(final Collection<String> names) {
                usedColumns = true;
                return super.set(names);
            }

            @Override
            public CqlBuilder set(final Map<String, Object> values) {
                usedMap = true;
                return super.set(values);
            }
        }

        final CustomBuilder builder = new CustomBuilder();
        final SP result = builder.set("columnName").set("otherName", 42).build();
        assertTrue(builder.usedColumns);
        assertTrue(builder.usedMap);
        assertEquals("UPDATE items SET column_name = ?, other_name = ?", result.query());
        assertEquals(List.of(42), result.parameters());
    }

    @Test
    void invalidOrExcludedMapEntriesAreCheckedBeforeAnyBinding() {
        final var dsl = CqlBuilder.Dsl.PSC;
        final Map<String, Object> malformed = new AbstractMap<>() {
            @Override
            public Set<Entry<String, Object>> entrySet() {
                return Collections.singleton(null);
            }
        };

        final var update = dsl.update(Account.class);
        assertThrows(IllegalArgumentException.class, () -> update.set(malformed));
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(malformed));
        final Map<String, Object> row = new LinkedHashMap<>();
        row.put("note", null);
        row.put("label", "display");
        row.put(" ", "skip");
        final SP result = update.set(row, Set.of(" ")).build();
        assertEquals("UPDATE items SET note = ?, full_name = ?", result.query());
        assertEquals(Arrays.asList(null, "display"), result.parameters());
        assertEquals(3, row.size());
    }

    @Test
    void takingAColumnSnapshotCannotLoseEqualButDistinctKeys() {
        final var dsl = CqlBuilder.Dsl.PSC;
        final Map<String, Object> values = new IdentityHashMap<>();
        values.put(new String("label"), null);
        values.put(new String("label"), "value");
        values.put("note", 2);
        final var update = dsl.update(Account.class);
        assertThrows(IllegalArgumentException.class, () -> update.set(values, Set.of("note")));
        assertThrows(IllegalArgumentException.class, () -> update.set(values));
        assertThrows(IllegalArgumentException.class, () -> update.set((Object) values));
        assertThrows(IllegalArgumentException.class, () -> dsl.insert(values).into(Account.class).build());
        assertThrows(IllegalArgumentException.class, () -> dsl.insert((Object) values).into(Account.class).build());
        assertThrows(IllegalArgumentException.class, () -> dsl.batchInsert(List.of(values)).into(Account.class).build());
        final Map<String, String> aliases = new IdentityHashMap<>();
        aliases.put(new String("label"), "a");
        aliases.put(new String("label"), "b");
        assertThrows(IllegalArgumentException.class, () -> dsl.select(aliases).from(Account.class).build());
        assertEquals(3, values.size());
        assertEquals(2, aliases.size());
        final SP result = update.set("label", "kept").build();
        assertEquals("UPDATE items SET full_name = ?", result.query());
        assertEquals(List.of("kept"), result.parameters());
    }

    @Test
    void assignmentValidationAndRenderingShareOneTraversalOfTheSource() {
        final Collection<String> columns = new AbstractCollection<>() {
            private boolean consumed;

            @Override
            public int size() {
                return 1;
            }

            @Override
            public Iterator<String> iterator() {
                assertFalse(consumed, "The second view could contain different columns");
                consumed = true;
                return List.of("label").iterator();
            }
        };

        final Map<String, Object> values = new AbstractMap<>() {
            private boolean consumed;

            @Override
            public Set<Entry<String, Object>> entrySet() {
                assertFalse(consumed, "Read the keys and values from the same snapshot");
                consumed = true;
                return Set.of(Map.entry("extraField", 42));
            }
        };

        final SP result = CqlBuilder.Dsl.PSC.update(Account.class).set(columns).set(values).where(Filters.eq("id", 1)).build();
        assertEquals("UPDATE items SET full_name = ?, extra_field = ? WHERE user_id = ?", result.query());
        assertEquals(List.of(42, 1), result.parameters());
    }

    @ParameterizedTest
    @ValueSource(strings = { "ttl", "timestamp", "where", "if", "append", "build" })
    void aGetterCannotRewriteTheStatementOutsideItsAssignment(final String operation) {
        final var update = CqlBuilder.Dsl.NSC.update(Account.class).set("label", "first");
        final ReentrantBean bean = new ReentrantBean();
        bean.onRead = () -> {
            switch (operation) {
                case "ttl" -> update.usingTTL(42);
                case "timestamp" -> update.usingTimestamp(420L);
                case "where" -> update.where(Filters.eq("id", 2));
                case "if" -> update.where(Filters.eq("id", 2)).ifExists();
                case "append" -> update.append("note = ?");
                case "build" -> update.build();
                default -> throw new AssertionError(operation);
            }
            throw new IllegalArgumentException("The nested call should have failed");
        };

        assertThrows(IllegalStateException.class, () -> update.set(bean));
        final SP result = update.usingTTL(8).set("note", "ok").where(Filters.eq("id", 7)).ifExists().build();
        assertEquals("UPDATE items USING TTL 8 SET full_name = :label, note = :note WHERE user_id = :id IF EXISTS", result.query());
        assertEquals(List.of("first", "ok", 7), result.parameters());
    }

    @Test
    void explicitAssignmentsCannotClaimKeysOfABeanIntroducedLater() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update("items").set("\"id\"");
        assertThrows(IllegalArgumentException.class, () -> update.set(Ordinary.class));
        assertEquals("UPDATE items SET \"id\" = ?, label = ?", update.set("label").build().query());
    }

    @Table(name = "items")
    public record Account(@Id @Column(name = "user_id") long id, @Column(name = "full_name") String label) {
    }

    public record Attempt(@Column(name = "USER_ID") long alternate, String preview) {
    }

    public record Patch(@Id @Column(name = "section_id") int section, @Column(name = "details") String label) {
    }

    public record QuotedPatch(@Column(name = "\"USER_ID\"") int version) {
    }

    @Test
    void aDifferentSetClassCannotAssignTheOriginalTableKey() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update(Account.class).usingTTL(60);
        assertThrows(IllegalArgumentException.class, () -> update.set(Attempt.class));
        assertThrows(IllegalArgumentException.class, () -> update.set(new Attempt(7, "failed")));
        // Rejecting a replacement leaves the implicit SET list and its original mapping intact.
        final SP result = update.where(Filters.eq("id", 3L)).build();
        assertEquals("UPDATE items USING TTL 60 SET full_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of(3L), result.parameters());
    }

    @Test
    void aDifferentSetBeanMapsItsValuesWithoutChangingLaterAssignmentsOrPredicates() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update("archive", Account.class).set(new Patch(7, "memo"));
        assertThrows(IllegalArgumentException.class, () -> update.set("user_id", 2));
        assertThrows(IllegalArgumentException.class, () -> update.set("details", "repeated"));
        assertThrows(IllegalArgumentException.class, () -> update.set(Map.of("sectionId", 8)));
        final SP result = update.set(new QuotedPatch(4)).set("label", "name").where(Filters.eq("id", 3L)).build();
        assertEquals("UPDATE archive SET details = ?, \"USER_ID\" = ?, full_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of("memo", 4, "name", 3L), result.parameters());
    }

    @Test
    void theFirstSuccessfulSetBeanEstablishesTheMappingForAnUntypedUpdate() {
        final CqlBuilder update = CqlBuilder.Dsl.NSC.update("items").set(new Account(3, "name"));
        assertThrows(IllegalArgumentException.class, () -> update.set(Attempt.class));
        update.set(Patch.class);
        assertThrows(IllegalArgumentException.class, () -> update.set("id"));
        assertThrows(IllegalArgumentException.class, () -> update.set("\"section_id\""));
        final SP result = update.where(Filters.eq("id", 3L)).build();
        assertEquals("UPDATE items SET full_name = :label, details = :label_2 WHERE user_id = :id", result.query());
        assertEquals(List.of("name", 3L), result.parameters());
    }

    @Test
    void aFailedSetCannotReserveAnotherKeyOrReplaceTheTableMapping() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update(Account.class).set("details", "memo");
        assertThrows(IllegalArgumentException.class, () -> update.set(new Patch(1, "repeated")));
        final SP result = update.set("sectionId", 2).where(Filters.eq("id", 3L)).build();
        assertEquals("UPDATE items SET details = ?, section_id = ? WHERE user_id = ?", result.query());
        assertEquals(List.of("memo", 2, 3L), result.parameters());
    }

    @Test
    void keywordSpellingsUseTheNameTheParentBuilderActuallyRenders() {
        // The SQL renderer preserves this uppercase literal keyword even under CAMEL_CASE.
        final CqlBuilder.Dsl plc = CqlBuilder.Dsl.PLC;
        final CqlBuilder update = plc.update("items").set("CURRENT_TIMESTAMP", 1);
        assertThrows(IllegalArgumentException.class, () -> update.set("\"current_timestamp\""));
        assertEquals("UPDATE items SET CURRENT_TIMESTAMP = ?, currentTimestamp = ?", update.set("currentTimestamp", 2).build().query());
        final List<String> repeated = List.of("CURRENT_TIMESTAMP", "\"current_timestamp\"");
        assertThrows(IllegalArgumentException.class, () -> plc.insert(repeated).into("items").build());
        assertThrows(IllegalArgumentException.class, () -> plc.delete(repeated).from("items").build());
    }

    public record SecondPatch(@Id @Column(name = "region_id") int region, @Column(name = "summary") String label) {
    }

    public record BrokenPatch(@Id @Column(name = "region_id") int region, @Column(name = "bad$$") String description) {
    }

    @Test
    void keyChecksSurviveMultipleMappingsAndAParentRenderingFailure() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update(Account.class).set(new Patch(1, "memo"));
        assertThrows(IllegalArgumentException.class, () -> update.set(new BrokenPatch(2, "invalid")));
        // Rendering failed after switching the parent to BrokenPatch. Its keys must not be retained.
        final SP result = update.set("regionId", 2).set("label", "Alice").where(Filters.eq("id", 3L)).build();
        assertEquals("UPDATE items SET details = ?, region_id = ?, full_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of("memo", 2, "Alice", 3L), result.parameters());

        final CqlBuilder multi = CqlBuilder.Dsl.PSC.update(Account.class).set(Patch.class).set(SecondPatch.class);
        for (final String key : List.of("section_id", "region_id", "user_id")) {
            assertThrows(IllegalArgumentException.class, () -> multi.set(key), key);
        }
        assertEquals("UPDATE items SET details = ?, summary = ? WHERE user_id = ?", multi.where(Filters.eq("id", 3L)).build().query());
    }

    @Test
    void afterWhereTheBuilderReportsClauseOrderBeforeCheckingDuplicateOrKeyNames() {
        final CqlBuilder update = CqlBuilder.Dsl.PSC.update(Account.class).set("label", "name").where(Filters.eq("id", 7));
        assertThrows(IllegalStateException.class, () -> update.set(Map.of("label", "new")));
        assertThrows(IllegalStateException.class, () -> update.set(List.of("user_id")));
        assertThrows(IllegalStateException.class, () -> update.set(Account.class));
        assertThrows(IllegalStateException.class, () -> update.set(new Attempt(9, "late")));
        final SP result = update.build();
        assertEquals("UPDATE items SET full_name = ? WHERE user_id = ?", result.query());
        assertEquals(List.of("name", 7), result.parameters());
    }

    @Test
    void implicitAndExplicitMutationsCannotAddressAKeyThroughAnotherProperty() {
        final CqlBuilder.Dsl psc = CqlBuilder.Dsl.PSC;
        final Folded row = new Folded(9L, "value", "memo");
        assertThrows(IllegalArgumentException.class, () -> psc.update(Folded.class).build());
        assertThrows(IllegalArgumentException.class, () -> psc.update("items").set(Folded.class).build());
        assertThrows(IllegalArgumentException.class, () -> psc.update("items").set(row).build());
        assertThrows(IllegalArgumentException.class, () -> psc.update(Folded.class).set("label", "value").build());
        assertThrows(IllegalArgumentException.class, () -> psc.update(Folded.class).set(Map.of("label", "value", "note", "memo"), Set.of("note")).build());
        assertThrows(IllegalArgumentException.class, () -> psc.delete(Folded.class).from("items").build());
        assertThrows(IllegalArgumentException.class, () -> psc.delete("label").from(Folded.class).build());

        assertEquals("UPDATE items SET note = ?", psc.update(Folded.class).set("note").build().query());
        assertEquals("UPDATE items SET note = ?", psc.update("items").set(row, Set.of("label")).build().query());
        assertEquals("UPDATE items SET upc = ?, note = ?", psc.update(Quoted.class).build().query());
        assertEquals("DELETE upc, note FROM items", psc.delete(Quoted.class).from("items").build().query());
    }

    @Test
    void aColumnMayOnlyBeAssignedOnceEvenWithoutEntityMetadata() {
        final CqlBuilder.Dsl psc = CqlBuilder.Dsl.PSC;
        assertThrows(IllegalArgumentException.class, () -> psc.insert(List.of("displayName", "\"display_name\"")).into("items").build());
        assertThrows(IllegalArgumentException.class, () -> psc.delete(List.of("displayName", "\"display_name\"")).from("items").build());
        assertThrows(IllegalArgumentException.class, () -> psc.update("items").set(Map.of("displayName", "a", "\"display_name\"", "b")).build());
        assertEquals("UPDATE items SET display_name = ?, \"Display_Name\" = ?",
                psc.update("items").set(List.of("displayName", "\"Display_Name\"")).build().query());
    }

    @Test
    void generatedSelectsAvoidAliasesThatShadowAStorageColumn() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final var key = Filters.eq("id", 9L);
        assertEquals("SELECT label, id, note AS \"note\" FROM items WHERE label = :id", current.exposedPrepareQuery(Swapped.class, null, key, 0).query());
        assertEquals("SELECT id FROM items WHERE label = :id", current.exposedPrepareQuery(Swapped.class, List.of("label"), key, 0).query());
        assertEquals("SELECT label AS \"chosen\" FROM items", CqlBuilder.Dsl.PSC.select(Map.of("id", "chosen")).from(Swapped.class).build().query());

        final Swapped row = new Swapped(9L, "value", "memo");
        final SP insert = current.exposedPrepareInsert(row);
        assertEquals("INSERT INTO items (label, id, note) VALUES (:id, :label, :note)", insert.query());
        assertEquals(List.of(9L, "value", "memo"), insert.parameters());
        final SP update = current.exposedPrepareUpdate(row, List.of("label"));
        assertEquals("UPDATE items SET id = :label WHERE label = :id", update.query());
        assertEquals(List.of("value", 9L), update.parameters());
    }

    @Test
    void unquotedNamesAreFoldedWhenCheckingForPrimaryKeyAssignments() {
        final TestCassandraExecutor current = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final Folded row = new Folded(9L, "value", "memo");
        final var key = Filters.eq("id", 9L);
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareInsert(row));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(row, List.of("label")));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareUpdate(Folded.class, Map.of("label", "value"), key));
        assertThrows(IllegalArgumentException.class, () -> current.exposedPrepareDelete(Folded.class, List.of("label"), key));
        assertEquals("UPDATE items SET note = :note WHERE UPC = :id", current.exposedPrepareUpdate(row, List.of("note")).query());

        final Quoted distinct = new Quoted(9L, "value", "memo");
        assertEquals("INSERT INTO items (\"UPC\", upc, note) VALUES (:id, :label, :note)", current.exposedPrepareInsert(distinct).query());
        assertEquals("UPDATE items SET upc = :label WHERE \"UPC\" = :id", current.exposedPrepareUpdate(distinct, List.of("label")).query());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesAllPropertyQueryForNamingPolicy(NamingCase names) {
        TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        SP statement = current.exposedPrepareQuery(NamingEntity.class, null, Filters.eq("accountId", 1L), 0);

        assertEquals("SELECT " + names.projection() + " FROM people WHERE " + names.keyColumn() + " = :accountId", statement.query());
        assertEquals(List.of(1L), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesColumnDeleteForNamingPolicy(NamingCase names) {
        TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        SP statement = current.exposedPrepareDelete(NamingEntity.class, List.of("displayName"), Filters.eq("accountId", 1L));

        assertEquals("DELETE " + names.valueColumn() + " FROM people WHERE " + names.keyColumn() + " = :accountId", statement.query());
        assertEquals(List.of(1L), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesEntityInsertForNamingPolicy(NamingCase names) {
        TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        SP statement = current.exposedPrepareInsert(namingEntity());

        assertEquals("INSERT INTO people (" + names.keyColumn() + ", " + names.valueColumn() + ") VALUES (:accountId, :displayName)", statement.query());
        assertEquals(List.of(1L, "Ada"), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesEntityUpdateForNamingPolicy(NamingCase names) {
        TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        SP statement = current.exposedPrepareUpdate(namingEntity(), List.of("displayName"));

        assertEquals("UPDATE people SET " + names.valueColumn() + " = :displayName WHERE " + names.keyColumn() + " = :accountId", statement.query());
        assertEquals(List.of("Ada", 1L), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesMapInsertForNamingPolicy(NamingCase names) {
        TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("accountId", 1L);
        properties.put("displayName", "Ada");
        SP statement = current.exposedPrepareInsert(NamingEntity.class, properties);

        assertEquals("INSERT INTO people (" + names.keyColumn() + ", " + names.valueColumn() + ") VALUES (:accountId, :displayName)", statement.query());
        assertEquals(List.of(1L, "Ada"), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesMapUpdateForNamingPolicy(NamingCase names) {
        TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        SP statement = current.exposedPrepareUpdate(NamingEntity.class, Map.of("displayName", "Ada"), Filters.eq("accountId", 1L));

        assertEquals("UPDATE people SET " + names.valueColumn() + " = :displayName WHERE " + names.keyColumn() + " = :accountId", statement.query());
        assertEquals(List.of("Ada", 1L), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesRowDeleteForNamingPolicy(NamingCase names) {
        TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        SP statement = current.exposedPrepareDelete(NamingEntity.class, null, Filters.eq("accountId", 1L));

        assertEquals("DELETE FROM people WHERE " + names.keyColumn() + " = :accountId", statement.query());
        assertEquals(List.of(1L), statement.parameters());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("namingPolicies")
    void preparesSelectedPropertyQueryAndLimitForNamingPolicy(NamingCase names) {
        TestCassandraExecutor current = new TestCassandraExecutor(names.policy());
        SP statement = current.exposedPrepareQuery(NamingEntity.class, List.of("accountId", "displayName"), Filters.eq("accountId", 1L), 5);

        assertEquals("SELECT " + names.projection() + " FROM people WHERE " + names.keyColumn() + " = :accountId LIMIT 5", statement.query());
        assertEquals(List.of(1L), statement.parameters());
    }

    @Test
    public void test_failedDeleteConditionReleasesInternalBuilder() throws Exception {
        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            for (final Collection<String> properties : Arrays.asList(null, List.of("name"))) {
                assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                        () -> current.exposedPrepareDelete(TestEntity.class, properties, Filters.or(Filters.eq("id", 1), Filters.eq("id", 2))));
            }
        }
    }

    @Test
    public void test_failedInsertReleasesInternalBuilder() throws Exception {
        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class, () -> current.exposedPrepareInsert(new TestEntity()));
        }
    }

    @Test
    public void test_failedQueryReleasesInternalBuilder() throws Exception {
        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            for (final Collection<String> properties : Arrays.asList(null, List.of("name"))) {
                assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                        () -> current.exposedPrepareQuery(TestEntity.class, properties, Filters.or(Filters.eq("id", 1), Filters.eq("id", 2)), 1));
            }
        }
    }

    @Test
    public void test_failedTableMappingReleasesInternalBuilder() throws Exception {
        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class, () -> current.exposedPrepareInsert(BadTableEntity.class, Map.of("name", "value")));
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class, () -> current.exposedPrepareQuery(BadTableEntity.class, List.of("name"), null, 0));
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                    () -> current.exposedPrepareDelete(BadTableEntity.class, List.of("name"), Filters.eq("id", 1)));
            // The update and whole-row delete factories validate the derived table name up front (CqlBuilder
            // update(Class)/deleteFrom(Class) checkCqlTableReference), so these fail at factory time too.
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                    () -> current.exposedPrepareUpdate(BadTableEntity.class, Map.of("name", "value"), Filters.eq("id", 1)));
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                    () -> current.exposedPrepareDelete(BadTableEntity.class, null, Filters.eq("id", 1)));
        }
    }

    @Test
    public void test_failedUpdateConditionReleasesInternalBuilder() throws Exception {
        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            assertRejectedWithoutBuilderLeak(IllegalArgumentException.class,
                    () -> current.exposedPrepareUpdate(TestEntity.class, Map.of("name", "value"), Filters.or(Filters.eq("id", 1), Filters.eq("id", 2))));
        }
    }

    @Test
    public void test_failedUpdateGetterReleasesInternalBuilder() throws Exception {
        final ThrowingUpdateEntity entity = new ThrowingUpdateEntity();
        entity.setId(1L);
        for (final NamingPolicy policy : List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE)) {
            final TestCassandraExecutor current = new TestCassandraExecutor(policy);
            assertRejectedWithoutBuilderLeak(RuntimeException.class, () -> current.exposedPrepareUpdate(entity, List.of("name")));
        }
    }

    @Test
    public void testParseCql_passThrough() {
        // parseCql() through the executor; defaults (no cqlMapper) -> ParsedCql.parse
        com.landawn.abacus.da.cassandra.ParsedCql parsed = executor.exposedParseCql("SELECT * FROM t WHERE id = ?");
        assertNotNull(parsed);
        assertEquals(1, parsed.parameterCount());
    }

    @Test
    public void testParseCql_withMapper_fallbackToParse() {
        CqlMapper mapper = new CqlMapper();
        TestCassandraExecutor mapExec = new TestCassandraExecutor(mapper, NamingPolicy.SNAKE_CASE);
        ParsedCql parsed = mapExec.exposedParseCql("SELECT * FROM t WHERE id = ?");
        assertNotNull(parsed);
        assertEquals(1, parsed.parameterCount());
    }

    @Test
    public void testParseCql_withMapper_passesThroughMapper() {
        CqlMapper mapper = new CqlMapper();
        mapper.add("findById", "SELECT * FROM t WHERE id = ?", new HashMap<>());
        TestCassandraExecutor mapExec = new TestCassandraExecutor(mapper, NamingPolicy.SNAKE_CASE);
        ParsedCql parsed = mapExec.exposedParseCql("findById");
        assertNotNull(parsed);
        assertEquals(1, parsed.parameterCount());
    }

    @Test
    public void testPrepareBatchMapUpdateValidatesPrimaryKeys() {
        final Map<String, Object> valid = new HashMap<>();
        valid.put("id", 7L);
        valid.put("name", "updated");
        final SP statement = executor.prepareBatchMapUpdateForTest(TestEntity.class, valid);
        assertTrue(statement.query().contains("WHERE id = :id"), statement.query());

        assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdateForTest(TestEntity.class, Map.of("name", "updated")));
        assertThrows(IllegalArgumentException.class, () -> executor.prepareBatchMapUpdateForTest(TestEntity.class, Map.of("id", 7L)));
    }

    @Test
    public void testPrepareDelete_nullCondition() {
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareDelete(TestEntity.class, null, null));
    }

    @Test
    public void testPrepareDelete_rejectsPrimaryKeyProperty() {
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareDelete(TestEntity.class, Arrays.asList("id"), Filters.eq("id", 1L)));
    }

    @Test
    public void testPrepareQuery_nullCondition_noLimit() {
        SP sp = executor.exposedPrepareQuery(TestEntity.class, null, null, 0);
        assertNotNull(sp);
        assertTrue(sp.query().toUpperCase().contains("SELECT"));
    }

    @Test
    public void testPrepareQuery_threeArgsOverload() {
        SP sp = executor.exposedPrepareQueryThreeArgs(TestEntity.class, null, Filters.eq("id", 1L));
        assertNotNull(sp);
        assertTrue(sp.query().toUpperCase().contains("SELECT"));
    }

    @Test
    public void testPrepareUpdate_classMapNullCondition() {
        Map<String, Object> props = new HashMap<>();
        props.put("name", "x");

        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(TestEntity.class, props, null));
    }

    @Test
    public void testPrepareUpdate_classMapRejectsPrimaryKeyProperty() {
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(TestEntity.class, Map.of("id", 2L), Filters.eq("id", 1L)));
    }

    @Test
    public void testPrepareUpdate_entityMissingKey_throwsIAE() {
        TestEntity e = new TestEntity();
        e.setName("u1");

        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(e, Arrays.asList("name")));
    }

    @Test
    public void testPrepareUpdate_entityRejectsPrimaryKeyProperty() {
        TestEntity e = new TestEntity();
        e.setId(1L);

        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareUpdate(e, Arrays.asList("id")));
    }

    // by insert() before calling into()") for an all-null bean instead.
    @Test
    public void testSliceN_insert_entityWithNoInsertableProperties_throwsIAE() {
        assertThrows(IllegalArgumentException.class, () -> executor.insert(new TestEntity()));
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareInsert(new TestEntity()));
    }

    // ---- 2026-10-24 sliceF ----

    // The query builder's insert(entity) dropped the key columns when every key value was 0 (SQL's "generated id" convention);
    // Cassandra has no generated keys and rejects an INSERT without a primary-key column, so key 0 could not be inserted.
    @Test
    public void test_sliceF_insertEntityKeepsZeroValuedKeyColumns() {
        final SliceFZeroKeyEntity single = new SliceFZeroKeyEntity();
        single.setName("zero");

        final SliceFZeroCompositeKeyEntity composite = new SliceFZeroCompositeKeyEntity();
        composite.setValue("v");

        final SliceFZeroCompositeKeyEntity partlyZero = new SliceFZeroCompositeKeyEntity();
        partlyZero.setClusteringKey(5L);
        partlyZero.setValue("v");

        final SliceFNullableKeyEntity nullKey = new SliceFNullableKeyEntity();
        nullKey.setName("n");

        final SliceFNullableKeyEntity conventionalZeroId = new SliceFNullableKeyEntity();
        conventionalZeroId.setId(0L);
        conventionalZeroId.setName("n");

        final TestCassandraExecutor snake = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final TestCassandraExecutor screaming = new TestCassandraExecutor(NamingPolicy.SCREAMING_SNAKE_CASE);
        final TestCassandraExecutor camel = new TestCassandraExecutor(NamingPolicy.CAMEL_CASE);

        org.junit.jupiter.api.Assertions.assertAll(
                () -> assertInsert("INSERT INTO slicef_zero_keys (bucket, name) VALUES (:bucket, :name)", List.of(0, "zero"),
                        snake.exposedPrepareInsert(single)),
                () -> assertInsert("INSERT INTO slicef_zero_keys (BUCKET, NAME) VALUES (:bucket, :name)", List.of(0, "zero"),
                        screaming.exposedPrepareInsert(single)),
                () -> assertInsert("INSERT INTO slicef_zero_keys (bucket, name) VALUES (:bucket, :name)", List.of(0, "zero"),
                        camel.exposedPrepareInsert(single)),
                () -> assertInsert("INSERT INTO slicef_zero_pairs (partition_key, clustering_key, value) VALUES (:partitionKey, :clusteringKey, :value)",
                        List.of(0, 0L, "v"), snake.exposedPrepareInsert(composite)),
                () -> assertInsert("INSERT INTO slicef_zero_pairs (partition_key, clustering_key, value) VALUES (:partitionKey, :clusteringKey, :value)",
                        List.of(0, 5L, "v"), snake.exposedPrepareInsert(partlyZero)),
                // A property named "id" is the key by convention (no @Id): its 0 is kept too, while a null key is still left out.
                () -> assertInsert("INSERT INTO slicef_nullable_keys (id, name) VALUES (:id, :name)", List.of(0L, "n"),
                        snake.exposedPrepareInsert(conventionalZeroId)),
                () -> assertInsert("INSERT INTO slicef_nullable_keys (name) VALUES (:name)", List.of("n"), snake.exposedPrepareInsert(nullKey)));
    }

    @Test
    public void test_sliceF_insertAndAsyncInsertSendZeroValuedKey() {
        final SliceFZeroKeyEntity entity = new SliceFZeroKeyEntity();
        entity.setName("zero");

        final RecordingExecutor recording = new RecordingExecutor();
        recording.insert(entity);
        recording.recordingAsync().insert(entity);

        assertEquals(List.of("INSERT INTO slicef_zero_keys (bucket, name) VALUES (:bucket, :name) [0, zero]",
                "INSERT INTO slicef_zero_keys (bucket, name) VALUES (:bucket, :name) [0, zero]"), recording.recorded);
    }

    @Test
    public void test_sliceF_insertEntityStillRejectsNonBeanAndValuelessEntity() {
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("bucket", 1);

        org.junit.jupiter.api.Assertions.assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareInsert(map)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareInsert("bucket")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareInsert(new SliceFNullableKeyEntity())).getMessage()
                        .startsWith("No insertable property value specified in entity of class: ")));
    }

    private static void assertInsert(final String expectedQuery, final List<Object> expectedParameters, final SP statement) {
        assertEquals(expectedQuery, statement.query());
        assertEquals(expectedParameters, statement.parameters());
    }

    @Table("slicef_zero_keys")
    public static class SliceFZeroKeyEntity {
        @Id
        private int bucket;
        private String name;

        public int getBucket() {
            return bucket;
        }

        public void setBucket(final int bucket) {
            this.bucket = bucket;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Table("slicef_zero_pairs")
    public static class SliceFZeroCompositeKeyEntity {
        @Id
        private int partitionKey;
        @Id
        private long clusteringKey;
        private String value;

        public int getPartitionKey() {
            return partitionKey;
        }

        public void setPartitionKey(final int partitionKey) {
            this.partitionKey = partitionKey;
        }

        public long getClusteringKey() {
            return clusteringKey;
        }

        public void setClusteringKey(final long clusteringKey) {
            this.clusteringKey = clusteringKey;
        }

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    @Table("slicef_nullable_keys")
    public static class SliceFNullableKeyEntity {
        private Long id;
        private String name;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    // ---- 2026-10-24 verify2 ----

    // Beans.isBeanClass accepts an @Entity-annotated Map subclass. The sliceF bean path read its getters instead of its entries
    // (INSERT INTO verify2_map_rows (empty) VALUES (:empty)); its entries are the columns, as the builder's insert(entity) writes them.
    @Test
    public void test_verify2_insertEntityMapSubclassWritesItsEntries() {
        final Verify2MapEntity entity = new Verify2MapEntity();
        entity.put("bucket", 0);
        entity.put("name", "x");

        final TestCassandraExecutor snake = new TestCassandraExecutor(NamingPolicy.SNAKE_CASE);
        final TestCassandraExecutor screaming = new TestCassandraExecutor(NamingPolicy.SCREAMING_SNAKE_CASE);
        final TestCassandraExecutor camel = new TestCassandraExecutor(NamingPolicy.CAMEL_CASE);
        final RecordingExecutor recording = new RecordingExecutor();
        recording.insert(entity);
        recording.recordingAsync().insert(entity);

        org.junit.jupiter.api.Assertions.assertAll(
                () -> assertInsert("INSERT INTO verify2_map_rows (bucket, name) VALUES (:bucket, :name)", List.of(0, "x"), snake.exposedPrepareInsert(entity)),
                () -> assertInsert("INSERT INTO verify2_map_rows (BUCKET, NAME) VALUES (:bucket, :name)", List.of(0, "x"),
                        screaming.exposedPrepareInsert(entity)),
                () -> assertInsert("INSERT INTO verify2_map_rows (bucket, name) VALUES (:bucket, :name)", List.of(0, "x"), camel.exposedPrepareInsert(entity)),
                () -> assertEquals(List.of("INSERT INTO verify2_map_rows (bucket, name) VALUES (:bucket, :name) [0, x]",
                        "INSERT INTO verify2_map_rows (bucket, name) VALUES (:bucket, :name) [0, x]"), recording.recorded),
                // An empty one is still rejected, with the builder's message.
                () -> assertEquals("entity map must not be empty",
                        assertThrows(IllegalArgumentException.class, () -> snake.exposedPrepareInsert(new Verify2MapEntity())).getMessage()));
    }

    @com.landawn.abacus.annotation.Entity
    @Table("verify2_map_rows")
    public static class Verify2MapEntity extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    // ---- 2026-10-24 r2 sliceF ----

    // Beans.isBeanClass accepts an @Entity-annotated Map subclass. With a key accessor (here the conventional Long "id"),
    // update(entity) and batchUpdate(entities, type) set the Map's own getters (UPDATE r2f_map_rows SET empty = :empty WHERE
    // id = :id) and lost the entries, and update(entity, names) rejected an entry name ("not found in bean class"). As for insert,
    // a Map entity's entries are its columns.
    @Test
    public void test_r2sliceF_updateMapEntitySetsItsEntries() {
        final R2FKeyedMapEntity entity = new R2FKeyedMapEntity();
        entity.setId(7L);
        entity.put("name", "x");
        entity.put("displayName", "Ada");

        final RecordingExecutor recording = new RecordingExecutor() {
            @Override
            protected TestStatement prepareBatchUpdateStatement(final Collection<?> entities, final Collection<String> propNamesToUpdate,
                    final TestBatchType type) {
                for (final Object e : entities) {
                    final SP cp = prepareUpdate(e, propNamesToUpdate);
                    recorded.add("batch " + cp.query() + " " + cp.parameters());
                }

                return new TestStatement();
            }
        };

        recording.update(entity);
        recording.update(entity, List.of("displayName"));
        recording.recordingAsync().update(entity, List.of("name"));
        recording.batchUpdate(List.of(entity), TestBatchType.LOGGED);
        recording.batchUpdate(List.of(entity), List.of("name"), TestBatchType.LOGGED);

        final R2FKeyedMapEntity keyOnly = new R2FKeyedMapEntity();
        keyOnly.setId(1L);

        org.junit.jupiter.api.Assertions.assertAll(
                () -> assertEquals(List.of("UPDATE r2f_map_rows SET name = :name, display_name = :displayName WHERE id = :id [x, Ada, 7]",
                        "UPDATE r2f_map_rows SET display_name = :displayName WHERE id = :id [Ada, 7]",
                        "UPDATE r2f_map_rows SET name = :name WHERE id = :id [x, 7]",
                        "batch UPDATE r2f_map_rows SET name = :name, display_name = :displayName WHERE id = :id [x, Ada, 7]",
                        "batch UPDATE r2f_map_rows SET name = :name WHERE id = :id [x, 7]"), recording.recorded),
                () -> assertEquals("UPDATE r2f_map_rows SET NAME = :name, DISPLAY_NAME = :displayName WHERE ID = :id",
                        new TestCassandraExecutor(NamingPolicy.SCREAMING_SNAKE_CASE).exposedPrepareUpdate(entity, List.of("name", "displayName")).query()),
                // A listed name without an entry is rejected (as an unknown bean property is), not bound as null.
                () -> assertEquals("No entry for property: missing in Map entity of class: " + R2FKeyedMapEntity.class.getCanonicalName(),
                        assertThrows(IllegalArgumentException.class, () -> recording.update(entity, List.of("missing"))).getMessage()),
                () -> assertThrows(IllegalArgumentException.class, () -> recording.update(entity, List.of("id"))),
                () -> assertEquals("No non-key entry to update in Map entity of class: " + R2FKeyedMapEntity.class.getCanonicalName(),
                        assertThrows(IllegalArgumentException.class, () -> recording.update(keyOnly)).getMessage()));
    }

    // Pins the update(String, Object...) overload note: with only the query, or the query and one Collection<String>, Java binds the
    // call to update(Object) / update(Object, Collection), which reject the String as a non-bean entity before any CQL runs.
    @Test
    public void test_r2sliceF_updateQueryOverloadResolution() {
        final RecordingExecutor recording = new RecordingExecutor();
        final String query = "UPDATE people SET display_name = ? WHERE account_id = ?";

        org.junit.jupiter.api.Assertions.assertAll(() -> assertTrue(
                assertThrows(IllegalArgumentException.class, () -> recording.update("UPDATE people SET display_name = 'x' WHERE account_id = 1")).getMessage()
                        .startsWith("Not a bean class: java.lang.String")),
                () -> assertTrue(assertThrows(IllegalArgumentException.class, () -> recording.update(query, Arrays.asList("x", "1"))).getMessage()
                        .startsWith("Not a bean class: java.lang.String")),
                () -> assertEquals(List.of(), recording.recorded));

        recording.update(query, new Object[] { "x", 1L });
        recording.update(query, "x", 1L);

        assertEquals(List.of(query + " [x, 1]", query + " [x, 1]"), recording.recorded);
    }

    // Pins the update docs: a null property value is bound as null (it clears the column), while insert leaves it out.
    @Test
    public void test_r2sliceF_updateBindsNullPropertyValues() {
        final NamingEntity entity = new NamingEntity();
        entity.setAccountId(1L);

        final RecordingExecutor recording = new RecordingExecutor();
        recording.update(entity);
        recording.update(entity, List.of("displayName"));
        recording.insert(entity);

        assertEquals(Arrays.asList("UPDATE people SET display_name = :displayName WHERE account_id = :accountId [null, 1]",
                "UPDATE people SET display_name = :displayName WHERE account_id = :accountId [null, 1]",
                "INSERT INTO people (account_id) VALUES (:accountId) [1]"), recording.recorded);
    }

    @com.landawn.abacus.annotation.Entity
    @Table("r2f_map_rows")
    public static class R2FKeyedMapEntity extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;

        public Long getId() {
            return (Long) get("id");
        }

        public void setId(final Long id) {
            put("id", id);
        }
    }

    // ---- 2026-10-27 sliceF ----

    // Pins the "Entity-to-CQL mapping" class doc: a bean-typed property without @Column (a sub-entity: a bean, or a List of
    // beans) is left out by an entity insert/update and by a select-all query, without an error; with @Column it is a column.
    // Also pins findFirst(Class, Condition)'s named bind markers (the doc used to claim '?' placeholders).
    @Test
    public void test_sliceF27_subEntityPropertiesAreLeftOutUnlessColumn() {
        final SliceF27Address address = new SliceF27Address();
        address.setStreet("Main");
        final SliceF27Person person = new SliceF27Person();
        person.setId(1L);
        person.setName("n");
        person.setHome(address);
        person.setWork(address);
        person.setHistory(List.of(address));

        final RecordingExecutor recording = new RecordingExecutor();
        recording.insert(person);
        recording.update(person);
        recording.list(SliceF27Person.class, (com.landawn.abacus.query.condition.Condition) null);
        recording.findFirst(SliceF27Person.class, Filters.eq("name", "n"));

        assertEquals(List.of("INSERT INTO f27_people (id, name, work) VALUES (:id, :name, :work) [1, n, Addr(Main)]",
                "UPDATE f27_people SET name = :name, work = :work WHERE id = :id [n, Addr(Main), 1]",
                "SELECT id AS \"id\", name AS \"name\", work AS \"work\" FROM f27_people []",
                "SELECT id AS \"id\", name AS \"name\", work AS \"work\" FROM f27_people WHERE name = :name LIMIT 1 [n]"), recording.recorded);
    }

    public static class SliceF27Address {
        private String street;

        public String getStreet() {
            return street;
        }

        public void setStreet(final String street) {
            this.street = street;
        }

        @Override
        public String toString() {
            return "Addr(" + street + ")";
        }
    }

    @Table("f27_people")
    public static class SliceF27Person {
        @Id
        private Long id;
        private String name;
        private SliceF27Address home; // a sub-entity: left out
        @com.landawn.abacus.annotation.Column
        private SliceF27Address work; // a column
        private List<SliceF27Address> history; // a sub-entity: left out

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public SliceF27Address getHome() {
            return home;
        }

        public void setHome(final SliceF27Address home) {
            this.home = home;
        }

        public SliceF27Address getWork() {
            return work;
        }

        public void setWork(final SliceF27Address work) {
            this.work = work;
        }

        public List<SliceF27Address> getHistory() {
            return history;
        }

        public void setHistory(final List<SliceF27Address> history) {
            this.history = history;
        }
    }

    private static java.util.stream.Stream<NamingCase> namingPolicies() {
        return java.util.stream.Stream.of(
                new NamingCase(NamingPolicy.SNAKE_CASE, "account_id", "display_name", "account_id AS \"accountId\", display_name AS \"displayName\""),
                new NamingCase(NamingPolicy.SCREAMING_SNAKE_CASE, "ACCOUNT_ID", "DISPLAY_NAME", "ACCOUNT_ID AS \"accountId\", DISPLAY_NAME AS \"displayName\""),
                new NamingCase(NamingPolicy.CAMEL_CASE, "accountId", "displayName", "accountId AS \"accountId\", displayName AS \"displayName\""));
    }

    private static NamingEntity namingEntity() {
        NamingEntity entity = new NamingEntity();
        entity.setAccountId(1L);
        entity.setDisplayName("Ada");
        return entity;
    }

    private record NamingCase(NamingPolicy policy, String keyColumn, String valueColumn, String projection) {
        @Override
        public String toString() {
            return policy.name();
        }
    }

    @Table("people")
    public static class NamingEntity {
        @Id
        private Long accountId;
        private String displayName;

        public Long getAccountId() {
            return accountId;
        }

        public void setAccountId(Long accountId) {
            this.accountId = accountId;
        }

        public String getDisplayName() {
            return displayName;
        }

        public void setDisplayName(String displayName) {
            this.displayName = displayName;
        }
    }
}
