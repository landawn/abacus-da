package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.da.azure.CosmosContainerExecutorFix20261214Test.InItem;
import com.landawn.abacus.da.azure.CosmosContainerExecutorFix20261214Test.ValP;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

/**
 * A property spelled like a projection modifier ({@code value}, also {@code distinct} or {@code top}) that is the projection of a
 * sub-query written in a raw expression, right before its {@code FROM}, stays the property.
 */
public class CosmosContainerExecutorFindings20261214Test extends MockitoTestBase {

    private static final NamingPolicy CAMEL = NamingPolicy.CAMEL_CASE;
    private static final NamingPolicy SCREAMING = NamingPolicy.SCREAMING_SNAKE_CASE;

    @Mock
    private CosmosContainer container;

    private ArgumentCaptor<SqlQuerySpec> query;

    @BeforeEach
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void setUp() {
        final CosmosPagedIterable<Object> rows = mock(CosmosPagedIterable.class);
        query = ArgumentCaptor.forClass(SqlQuerySpec.class);
        when(rows.streamByPage()).thenAnswer(CosmosPagedTestSupport.noPages());
        when(container.queryItems(query.capture(), any(), any())).thenReturn((CosmosPagedIterable) rows);
    }

    /**
     * Regression: {@code SELECT TOP 1 value FROM ...} and {@code SELECT DISTINCT value FROM ...} with a property {@code value} had
     * that projection written back as the keyword {@code VALUE}, leaving the sub-query without a projection (a syntax error in
     * Cosmos DB). Right before {@code FROM} the word is the projection, so it stays the property; as a modifier before a projection
     * it is still the keyword.
     */
    @Test
    public void testPropertyNamedLikeAModifierBeforeFromIsTheProjection() {
        assertAll(
                () -> assertEquals("SELECT * FROM valP c WHERE ARRAY_LENGTH(ARRAY(SELECT TOP 1 c[\"value\"] FROM t IN c.tags)) = 1",
                        where(CAMEL, ValP.class, Filters.expr("ARRAY_LENGTH(ARRAY(SELECT TOP 1 value FROM t IN c.tags)) = 1"))),
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT DISTINCT c[\"value\"] FROM t IN c.tags)",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT DISTINCT value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT c[\"value\"] FROM t IN c.tags)",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT value /* x */ FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VAL_P c WHERE ARRAY_LENGTH(ARRAY(SELECT TOP 1 c[\"VALUE\"] FROM T IN c.TAGS)) = 1",
                        where(SCREAMING, ValP.class, Filters.expr("ARRAY_LENGTH(ARRAY(SELECT TOP 1 value FROM t IN c.tags)) = 1"))),
                () -> assertEquals("SELECT * FROM VAL_P c WHERE EXISTS(SELECT DISTINCT c[\"VALUE\"] FROM T IN c.TAGS)",
                        where(SCREAMING, ValP.class, Filters.expr("EXISTS(SELECT DISTINCT value FROM t IN c.tags)"))),
                // unchanged: the modifier before a projection is the keyword, and the projection after VALUE is the property
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT value c[\"value\"] FROM t IN c.tags)",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT VALUE value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valP c WHERE EXISTS(SELECT DISTINCT value t FROM t IN c.tags)",
                        where(CAMEL, ValP.class, Filters.expr("EXISTS(SELECT DISTINCT VALUE t FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VAL_P c WHERE EXISTS(SELECT TOP 1 VALUE T FROM T IN c.TAGS)",
                        where(SCREAMING, ValP.class, Filters.expr("EXISTS(SELECT TOP 1 VALUE t FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM IN_ITEM c WHERE EXISTS(SELECT TOP 1 c[\"IN\"] FROM T IN c.TAGS)",
                        where(SCREAMING, InItem.class, Filters.expr("EXISTS(SELECT TOP 1 in FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM inItem c WHERE EXISTS(SELECT value c[\"in\"] FROM t IN c.tags)",
                        where(CAMEL, InItem.class, Filters.expr("EXISTS(SELECT VALUE in FROM t IN c.tags)"))));
    }

    private String where(final NamingPolicy namingPolicy, final Class<?> type, final Condition condition) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(null, condition, type).toList();

        return query.getValue().getQueryText();
    }
}
