package com.landawn.abacus.da.gcp;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.Mockito;

import com.landawn.abacus.da.QueryBuilderLeakAssertions;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

import lombok.Data;

/**
 * Verifies that rejected DML and query statements release pooled SQL builders without leaking them across naming policies.
 */
public class BigQueryBuilderLifecycleTest extends BigQueryExecutorTestSupport {

    private static final List<NamingPolicy> POLICIES = List.of(NamingPolicy.SNAKE_CASE, NamingPolicy.SCREAMING_SNAKE_CASE, NamingPolicy.CAMEL_CASE);

    @Test
    public void rejectedEntityInsertValueReleasesInternalSqlBuilder() {
        final SqlValueEntity entity = new SqlValueEntity();
        entity.setId(1L);
        entity.setValue(Filters.expr("/* only a comment */"));
        for (final NamingPolicy policy : POLICIES) {
            final BigQueryExecutor current = new BigQueryExecutor(mockBigQuery, policy);
            assertRejectedWithoutBuilderLeak(() -> current.insert(entity));
        }
        Mockito.verifyNoInteractions(mockBigQuery);
    }

    @Test
    public void rejectedInsertValueReleasesInternalSqlBuilder() {
        final Condition invalidCondition = Filters.expr("/* only a comment */");
        for (final NamingPolicy policy : POLICIES) {
            final BigQueryExecutor current = new BigQueryExecutor(mockBigQuery, policy);
            assertRejectedWithoutBuilderLeak(() -> current.insert(TestEntity.class, Map.of("name", invalidCondition)));
        }
        Mockito.verifyNoInteractions(mockBigQuery);
    }

    @Test
    public void rejectedEntityUpdateValueReleasesInternalSqlBuilder() {
        final SqlValueEntity entity = new SqlValueEntity();
        entity.setId(1L);
        entity.setValue(Filters.expr("/* only a comment */"));
        for (final NamingPolicy policy : POLICIES) {
            final BigQueryExecutor current = new BigQueryExecutor(mockBigQuery, policy);
            assertRejectedWithoutBuilderLeak(() -> current.update(entity, Set.of("id")));
        }
        Mockito.verifyNoInteractions(mockBigQuery);
    }

    @Test
    public void rejectedUpdateConditionReleasesInternalSqlBuilder() {
        final Condition invalidCondition = Filters.expr("/* only a comment */");
        for (final NamingPolicy policy : POLICIES) {
            final BigQueryExecutor current = new BigQueryExecutor(mockBigQuery, policy);
            assertRejectedWithoutBuilderLeak(() -> current.update(TestEntity.class, Map.of("name", "updated"), invalidCondition));
        }
        Mockito.verifyNoInteractions(mockBigQuery);
    }

    @Test
    public void rejectedUpdatePropertyReleasesInternalSqlBuilder() {
        for (final NamingPolicy policy : POLICIES) {
            final BigQueryExecutor current = new BigQueryExecutor(mockBigQuery, policy);
            assertRejectedWithoutBuilderLeak(() -> current.update(TestEntity.class, Map.of("name /* invalid column */", "updated"), Filters.eq("id", 1)));
        }
        Mockito.verifyNoInteractions(mockBigQuery);
    }

    @Test
    public void rejectedDeleteConditionReleasesInternalSqlBuilder() {
        final Condition invalidCondition = Filters.expr("/* only a comment */");
        for (final NamingPolicy policy : POLICIES) {
            final BigQueryExecutor current = new BigQueryExecutor(mockBigQuery, policy);
            assertRejectedWithoutBuilderLeak(() -> current.delete(TestEntity.class, invalidCondition));
        }
        Mockito.verifyNoInteractions(mockBigQuery);
    }

    @Test
    public void rejectedQueryConditionReleasesInternalSqlBuilder() {
        final Condition invalidCondition = Filters.expr("/* only a comment */");
        for (final NamingPolicy policy : POLICIES) {
            final BigQueryExecutor current = new BigQueryExecutor(mockBigQuery, policy);
            for (final Collection<String> properties : Arrays.asList(null, List.of("id"))) {
                assertRejectedWithoutBuilderLeak(() -> current.query(TestEntity.class, properties, invalidCondition));
            }
        }
        Mockito.verifyNoInteractions(mockBigQuery);
    }

    @Test
    public void rejectedQueryProjectionReleasesInternalSqlBuilder() {
        for (final NamingPolicy policy : POLICIES) {
            final BigQueryExecutor current = new BigQueryExecutor(mockBigQuery, policy);
            assertRejectedWithoutBuilderLeak(() -> current.query(TestEntity.class, List.of("id /* invalid column */"), null));
        }
        Mockito.verifyNoInteractions(mockBigQuery);
    }

    @Test
    public void rejectedDslFactoryCallDoesNotLeakSqlBuilder() {
        for (final NamingPolicy policy : POLICIES) {
            final BigQueryExecutor current = new BigQueryExecutor(mockBigQuery, policy);
            assertRejectedWithoutBuilderLeak(() -> current.query(TestEntity.class, List.of(""), null));
            assertRejectedWithoutBuilderLeak(() -> current.insert(TestEntity.class, Map.of("", "updated")));
            assertRejectedWithoutBuilderLeak(() -> current.insert(new SqlValueEntity()));
        }
        Mockito.verifyNoInteractions(mockBigQuery);
    }

    private static void assertRejectedWithoutBuilderLeak(final Executable action) {
        QueryBuilderLeakAssertions.assertRejectedWithoutBuilderLeak(IllegalArgumentException.class, action,
                "A rejected query must release the executor-owned builder");
    }

    @Data
    public static class SqlValueEntity {
        private Long id;
        private Condition value;
    }
}
