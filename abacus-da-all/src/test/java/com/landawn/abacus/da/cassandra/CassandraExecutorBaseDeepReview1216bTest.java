package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.query.AbstractQueryBuilder.SP;
import com.landawn.abacus.query.Filters;

/**
 * Deep review 2026-12-16b of {@link CassandraExecutorBase}: the protected {@code prepareDelete} hook no longer turns an empty
 * column list into a whole-row DELETE, batch row validation names the argument holding a {@code null} element, and
 * {@code exists(Class, Condition)} projects as documented.
 */
public class CassandraExecutorBaseDeepReview1216bTest extends CassandraExecutorBaseTestSupport {

    /** An empty, non-null column list rendered "DELETE FROM test_entity WHERE id = :id": the whole row, not "no columns". */
    @Test
    public void prepareDelete_emptyColumnList_isRejectedInsteadOfDeletingTheRow() {
        for (final List<String> empty : List.of(new ArrayList<String>(), List.<String> of())) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> executor.exposedPrepareDelete(TestEntity.class, empty, Filters.eq("id", 1L)));
            assertTrue(e.getMessage().contains("propNamesToDelete"), e.getMessage());
        }

        // null still deletes the row; a non-empty list still deletes only its columns.
        final SP row = executor.exposedPrepareDelete(TestEntity.class, null, Filters.eq("id", 1L));
        assertEquals("DELETE FROM test_entity WHERE id = :id", row.query());

        final SP column = executor.exposedPrepareDelete(TestEntity.class, List.of("name"), Filters.eq("id", 1L));
        assertEquals("DELETE name FROM test_entity WHERE id = :id", column.query());

        // A key column in the list and a null condition are still rejected.
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareDelete(TestEntity.class, List.of("id"), Filters.eq("id", 1L)));
        assertThrows(IllegalArgumentException.class, () -> executor.exposedPrepareDelete(TestEntity.class, null, null));
    }

    /** The public façades keep rejecting an empty list before preparing anything, sync and async alike. */
    @Test
    public void deleteFacades_emptyColumnList_stillRejected() {
        final RecordingExecutor recording = new RecordingExecutor();

        assertThrows(IllegalArgumentException.class, () -> recording.delete(TestEntity.class, new ArrayList<>(), Filters.eq("id", 1L)));
        assertThrows(IllegalArgumentException.class, () -> recording.recordingAsync().delete(TestEntity.class, new ArrayList<>(), Filters.eq("id", 1L)));
        assertTrue(recording.recorded.isEmpty(), recording.recorded.toString());
    }

    /** A null element was reported as "null element is found in collection", without saying which argument held it. */
    @Test
    public void checkBatchRows_nullElement_namesTheArgument() {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> CassandraExecutorBase.checkBatchRows(Arrays.asList(new TestEntity(), null), "entities"));
        assertTrue(e.getMessage().contains("entities"), e.getMessage());

        final IllegalArgumentException empty = assertThrows(IllegalArgumentException.class, () -> CassandraExecutorBase.checkBatchRows(Set.of(), "propsList"));
        assertTrue(empty.getMessage().contains("propsList"), empty.getMessage());

        // Collections that cannot hold null are accepted without a scan.
        CassandraExecutorBase.checkBatchRows(List.of(new TestEntity()), "entities");
    }

    /** exists(Class, Condition) selects the key columns with LIMIT 1, and every property's column for a class without a key. */
    @Test
    public void existsByCondition_projectsKeyColumnsOrEveryColumnWithoutKey() {
        final RecordingExecutor recording = new RecordingExecutor();

        recording.exists(CompositeKeyEntity.class, Filters.eq("value", "x"));
        recording.exists(SliceNKeylessEntity.class, Filters.eq("name", "x"));

        assertEquals(List.of("SELECT user_id AS \"userId\", session_id AS \"sessionId\" FROM composite_key_entity WHERE value = :value LIMIT 1 [x]",
                "SELECT name AS \"name\" FROM slice_n_keyless_entity WHERE name = :name LIMIT 1 [x]"), recording.recorded);
    }
}
