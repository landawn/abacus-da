package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Pins the documented rendering of a member name after a spaced {@code .} in a raw expression: the naming policy converts it
 * however the dot is spaced ({@code meta .firstName} included), as {@link CosmosContainerExecutor#streamItems(Condition, Class)}
 * documents.
 */
public class CosmosContainerExecutorDeepReview1216bTest extends MockitoTestBase {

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
     * The Javadoc claimed that a member name glued to a {@code .} that follows whitespace ({@code meta .firstName}) is not converted
     * by the naming policy; the SQL builder converts it like every other member name, whether or not the name is a property.
     */
    @Test
    public void testMemberNameAfterSpacedDotIsConvertedByTheNamingPolicy() {
        assertAll(
                () -> assertEquals("SELECT * FROM spaced_dot c WHERE c.meta . first_name = 1 AND c.meta .first_name = 2 AND c.meta.first_name = 3",
                        where(NamingPolicy.SNAKE_CASE, Filters.expr("meta . firstName = 1 AND meta .firstName = 2 AND meta.firstName = 3"))),
                () -> assertEquals("SELECT * FROM spaced_dot c WHERE c.meta .other_name = 1",
                        where(NamingPolicy.SNAKE_CASE, Filters.expr("meta .otherName = 1"))),
                () -> assertEquals("SELECT * FROM SPACED_DOT c WHERE c.META .FIRST_NAME = 1",
                        where(NamingPolicy.SCREAMING_SNAKE_CASE, Filters.expr("meta .firstName = 1"))),
                () -> assertEquals("SELECT * FROM spacedDot c WHERE c.meta .firstName = 1",
                        where(NamingPolicy.CAMEL_CASE, Filters.expr("meta .firstName = 1"))),
                () -> assertEquals("SELECT VALUE { \"meta .firstName\": c.meta .first_name } FROM spaced_dot c",
                        select(NamingPolicy.SNAKE_CASE, "meta .firstName")));
    }

    private String where(final NamingPolicy namingPolicy, final Condition condition) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(null, condition, SpacedDot.class).toList();

        return query.getValue().getQueryText();
    }

    private String select(final NamingPolicy namingPolicy, final String... selection) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(List.of(selection), null, SpacedDot.class).toList();

        return query.getValue().getQueryText();
    }

    public static class SpacedDot {
        public String id;
        public String firstName;
        public Map<String, Object> meta;
    }
}
