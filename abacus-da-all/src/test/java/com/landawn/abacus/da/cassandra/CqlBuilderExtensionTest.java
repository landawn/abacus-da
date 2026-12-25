package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SortDirection;
import com.landawn.abacus.query.condition.And;
import com.landawn.abacus.query.condition.Operator;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.OperationType;

class CqlBuilderExtensionTest {

    // An extension can stage its own rows without the DSL's upfront validation.
    private static final class StagedBuilder extends CqlBuilder {
        StagedBuilder(final OperationType operation) {
            super(PSC.sqlDialect);
            _op = operation;
        }

        void rows(final List<Map<String, Object>> rows) {
            _propsList = rows;
        }

        void select(final String column) {
            _propOrColumnNames = List.of(column);
        }
    }

    @Test
    void stagedRowsAreValidatedBeforeAnyBatchIsWritten() {
        final StagedBuilder builder = new StagedBuilder(OperationType.ADD);
        assertThrows(IllegalStateException.class, () -> builder.into("items"));
        builder.rows(List.of(Map.of()));
        assertThrows(IllegalArgumentException.class, () -> builder.into("items"));
        builder.rows(List.of(Map.of("id", 1), Map.of("name", "Ada")));
        final var failure = assertThrows(IllegalArgumentException.class, () -> builder.into("items"));
        assertTrue(failure.getMessage().contains("row 1"));

        builder.rows(List.of(Map.of("id", 1), Map.of("id", 2)));
        final var batch = builder.into("items").build();
        assertEquals("BEGIN BATCH INSERT INTO items (id) VALUES (?); INSERT INTO items (id) VALUES (?); APPLY BATCH", batch.query());
        assertEquals(List.of(1, 2), batch.parameters());
    }

    @Test
    void queryExtensionsMustSupplyColumnsAndOnlyOneFromClause() {
        final StagedBuilder builder = new StagedBuilder(OperationType.QUERY);
        builder.rows(List.of(Map.of("id", 1)));
        assertThrows(IllegalStateException.class, () -> builder.into("items"));
        builder.rows(null);
        assertThrows(IllegalStateException.class, () -> builder.appendOperationBeforeFrom("items"));
        builder.select("id");
        builder.from("items");
        assertThrows(IllegalStateException.class, () -> builder.appendOperationBeforeFrom("other"));
        assertEquals("SELECT id FROM items", builder.build().query());
    }

    @Test
    void rejectedSetOverloadsLeaveTheQueryUsable() {
        final CqlBuilder query = PSC.select("id").from("items");
        assertThrows(IllegalStateException.class, () -> query.set((Object) Map.of("name", "Ada"), Set.of()));
        assertThrows(IllegalStateException.class, () -> query.set(List.of("name")));
        assertThrows(IllegalStateException.class, () -> query.set(String.class, Set.of()));
        assertEquals("SELECT id FROM items", query.build().query());

        final CqlBuilder update = PSC.update("items");
        assertThrows(IllegalArgumentException.class, () -> update.set((Object) List.of("name"), Set.of()));
        assertEquals("UPDATE items SET name = ?", update.set("name", "Ada").build().query());
    }

    @Test
    void ordinaryTablesSupportBothOrderByOverloads() {
        assertEquals("SELECT id FROM items ORDER BY first_name DESC, last_name DESC",
                PSC.select("id").from("items").orderBy(List.of("firstName", "lastName"), SortDirection.DESC).build().query());
        assertEquals("SELECT id FROM items ORDER BY first_name ASC",
                PSC.select("id").from("items").orderBy(Map.of("firstName", SortDirection.ASC)).build().query());
    }

    @Test
    void dollarQuotedGroupItemCannotHideADirection() {
        final CqlBuilder query = PSC.select("id").from("items");
        assertThrows(IllegalArgumentException.class, () -> query.append(Filters.groupBy(Filters.expr("$$DESC$$ ASC"))));
        assertEquals("SELECT id FROM items GROUP BY id", query.groupBy("id").build().query());
    }

    @Test
    void nestedWhereIsRejectedEvenInsideASingleElementJunction() {
        final CqlBuilder query = PSC.select("id").from("items");
        // The built-in constructor rejects this already, but a custom condition can still expose such a tree.
        final And nested = mock(And.class);
        doReturn(Operator.AND).when(nested).operator();
        doReturn(ImmutableList.of(Filters.where(Filters.eq("id", 2)))).when(nested).conditions();
        final var failure = assertThrows(IllegalArgumentException.class, () -> query.appendCondition(nested));
        assertTrue(failure.getMessage().contains("Nested WHERE"));
        assertEquals("SELECT id FROM items", query.build().query());
    }

    @Test
    void timestampPrecedesConditionalDeleteEvenWhenTheConditionWasAppendedAsText() {
        assertEquals("DELETE FROM items USING TIMESTAMP 7 IF EXISTS", PSC.deleteFrom("items").append(" IF EXISTS").usingTimestampMicros(7).build().query());
    }

    @Test
    void aTrailingCommentInAnExpressionCannotConsumeALaterClause() {
        final CqlBuilder query = PSC.select("id").from("items");
        assertThrows(IllegalArgumentException.class, () -> query.appendStringExpr(" ", false));
        assertEquals("SELECT id FROM items WHERE id = 3 LIMIT 1", query.where("id = 3 -- chosen").limit(1).build().query());
    }
}
