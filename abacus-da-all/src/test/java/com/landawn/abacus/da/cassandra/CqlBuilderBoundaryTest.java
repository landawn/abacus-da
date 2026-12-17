package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.query.Filters;

class CqlBuilderBoundaryTest {
    public static class Keyed {
        @Id
        public long id;
        public String name;
    }

    @Test
    void diagnosticsIdentifyTheInvalidExpressionOrColumn() {
        final var blank = assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set("  "));
        assertTrue(blank.getMessage().contains("SET expression"), blank::getMessage);
        final var duplicate = assertThrows(IllegalArgumentException.class, () -> PSC.insert("firstName", "first_name").into("t").build());
        assertTrue(duplicate.getMessage().contains("Duplicate CQL column"), duplicate::getMessage);
        final var key = assertThrows(IllegalArgumentException.class, () -> PSC.delete("id").from(Keyed.class).build());
        assertTrue(key.getMessage().contains("Cannot modify a primary-key column"), key::getMessage);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = { "", " ", "a\"b", "a`b", "a\rb", "a\nb", "a--b", "a/*b", "a*/b" })
    void unsafeColumnAliasesAreRejectedBeforeRendering(final String alias) {
        assertThrows(IllegalArgumentException.class, () -> PSC.select(Collections.singletonMap("value", alias)).from("items").build());
    }

    @Test
    void repeatedIntoCallsKeepTheOriginalSingleAndBatchStatements() {
        final CqlBuilder single = PSC.insert("value").into("items", null);
        assertThrows(IllegalStateException.class, () -> single.into("other_items"));
        assertEquals("INSERT INTO items (value) VALUES (?)", single.build().query());
        final CqlBuilder batch = PSC.batchInsert(List.of(Map.of("value", 1), Map.of("value", 2))).into("items");
        assertThrows(IllegalStateException.class, () -> batch.into("other_items"));
        assertEquals("BEGIN BATCH INSERT INTO items (value) VALUES (?); INSERT INTO items (value) VALUES (?); APPLY BATCH", batch.build().query());
    }

    @Test
    void quotedTableIdentifiersRetainEscapedQuotes() {
        final String table = "\"key\"\"space\".\"table\"\"name\"";
        assertEquals("SELECT value FROM " + table, PSC.select("value").from(table).build().query());
    }

    @Test
    void invalidSetClassesFailWithoutChangingTheUpdate() {
        final CqlBuilder builder = PSC.update("items");
        assertThrows(IllegalArgumentException.class, () -> builder.set((Class<?>) null, Set.of()));
        assertThrows(IllegalArgumentException.class, () -> builder.set(String.class, Set.of()));
        assertEquals("UPDATE items SET value = ?", builder.set(Value.class, Set.of()).build().query());
    }

    @Test
    void mapEntitiesWithoutExclusionsTrackAssignmentsOnlyAfterSuccessfulRendering() {
        final CqlBuilder builder = PSC.update("items");
        assertThrows(IllegalArgumentException.class, () -> builder.set(Map.of(), Set.of()));
        builder.set(Map.of("firstName", "Ada"), Set.of());
        assertThrows(IllegalArgumentException.class, () -> builder.set("first_name"));
        final var statement = builder.where(Filters.eq("id", 1)).build();
        assertEquals("UPDATE items SET first_name = ? WHERE id = ?", statement.query());
        assertEquals(List.of("Ada", 1), statement.parameters());
    }

    public record MappedCost(String displayName, @Column(name = "cost$$") String cost) {
    }

    @Test
    void anUnclosedDollarQuoteInAMappedColumnRollsBackTheWholeSetList() {
        final CqlBuilder builder = PSC.update(MappedCost.class);
        final IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> builder.set(List.of("displayName", "cost")));
        assertTrue(failure.getMessage().contains("dollar-quoted string"), failure.getMessage());
        assertEquals("UPDATE mapped_cost SET display_name = ?", builder.set("displayName").build().query());
    }

    @Test
    void ifConditionsRejectSelectsAndNullOrderingComparisons() {
        final CqlBuilder select = PSC.select("value").from("items").where(Filters.eq("value", 1));
        assertThrows(IllegalStateException.class, () -> select.onlyIf(Filters.eq("value", 2)));
        assertEquals("SELECT value FROM items WHERE value = ?", select.build().query());
        final CqlBuilder update = PSC.update("items").set("value").where(Filters.eq("key", 1));
        assertThrows(IllegalArgumentException.class, () -> update.onlyIf(Filters.gt("value", null)));
        assertEquals("UPDATE items SET value = ? WHERE key = ?", update.build().query());
    }

    public static class Value {
        private String value;

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }
}
