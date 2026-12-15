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
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Table;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.condition.Condition;
import com.landawn.abacus.util.NamingPolicy;

/**
 * A {@code @Table} subquery source holding a string literal, a selection or condition naming a path with whitespace after a dot,
 * and a sub-query projecting a property {@code value} of an entity that also has a property {@code from}.
 */
public class CosmosContainerExecutorReviewFindings20261214Test extends MockitoTestBase {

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

    @Table("(SELECT VALUE t FROM t IN c.items WHERE t.kind = 'x')")
    public static class QuotedSubqueryItem {
        public String id;
    }

    @Table("(SELECT VALUE t FROM t IN c.items WHERE t.kind = ')' OR t.kind = \"a'b\")")
    public static class ParenInLiteralSubqueryItem {
        public String id;
    }

    @Table("o'neil")
    public static class QuoteTableItem {
        public String id;
    }

    @Table("(SELECT VALUE t FROM t IN c.items WHERE t.kind = 'x)")
    public static class UnclosedLiteralSubqueryItem {
        public String id;
    }

    /**
     * Regression: a {@code @Table} subquery source holding a string literal was dropped to {@code FROM c} like any source holding a
     * quote, silently losing its filter. Its quotes all close, so it is kept as written, as a subquery source without a literal is
     * (also with a {@code )} inside a literal). A source whose quote does not close (a name, or a subquery with an unclosed literal)
     * is still dropped.
     */
    @Test
    public void testSubquerySourceHoldingAStringLiteralIsKept() {
        assertAll(
                () -> assertEquals("SELECT * FROM (SELECT VALUE t FROM t IN c.items WHERE t.kind = 'x') c WHERE c.id = @p0",
                        query(QuotedSubqueryItem.class, null, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM (SELECT VALUE t FROM t IN c.items WHERE t.kind = ')' OR t.kind = \"a'b\") c WHERE c.id = @p0",
                        query(ParenInLiteralSubqueryItem.class, null, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT VALUE { \"id\": c.id } FROM (SELECT VALUE t FROM t IN c.items WHERE t.kind = 'x') c",
                        query(QuotedSubqueryItem.class, List.of("id"), null)),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", query(QuoteTableItem.class, null, Filters.eq("id", "1"))),
                () -> assertEquals("SELECT * FROM c WHERE c.id = @p0", query(UnclosedLiteralSubqueryItem.class, null, Filters.eq("id", "1"))));
    }

    public static class MetaItem {
        public String id;
        @Column("m")
        public Map<String, Object> meta;
    }

    /**
     * Regression: a name with whitespace after the item alias's dot ({@code c. meta.k}) failed with a
     * StringIndexOutOfBoundsException, in a condition and in a selection. Such a name is not a plain dotted name and is sent as
     * written (only a plain dotted name is resolved through a renamed {@code @Column} root); {@code meta.k} still is.
     */
    @Test
    public void testNameWithWhitespaceAfterTheAliasDotIsSentAsWritten() {
        assertAll(() -> assertEquals("SELECT * FROM metaItem c WHERE c.m.k = @p0", query(MetaItem.class, null, Filters.eq("meta.k", 1))),
                () -> assertEquals("SELECT * FROM metaItem c WHERE c. meta.k = 1", query(MetaItem.class, null, Filters.expr("c. meta.k = 1"))),
                () -> assertEquals("SELECT * FROM metaItem c WHERE c.meta. k = 1", query(MetaItem.class, null, Filters.expr("meta. k = 1"))));
    }

    public static class ValueFromItem {
        public String id;
        public Integer value;
        public Integer from;
        public List<String> tags;
    }

    /**
     * Regression: with properties {@code value} and {@code from} under SCREAMING_SNAKE_CASE (where the builder spells both like the
     * keywords), the projection {@code value} of {@code SELECT VALUE value FROM} was taken for the modifier, so its {@code FROM}
     * for the projection, which became the property ({@code SELECT VALUE c["VALUE"] c["FROM"] T IN c.TAGS}, a syntax error). The
     * {@code FROM} after the projection is the clause keyword. (Under CAMEL_CASE the query was already right; pinned.)
     */
    @Test
    public void testFromAfterAProjectionNamedLikeAModifierIsTheKeyword() {
        assertAll(
                () -> assertEquals("SELECT * FROM valueFromItem c WHERE EXISTS(SELECT value c[\"value\"] FROM t IN c.tags)",
                        query(ValueFromItem.class, null, Filters.expr("EXISTS(SELECT VALUE value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valueFromItem c WHERE EXISTS(SELECT TOP 1 c[\"value\"] FROM t IN c.tags)",
                        query(ValueFromItem.class, null, Filters.expr("EXISTS(SELECT TOP 1 value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valueFromItem c WHERE EXISTS(SELECT value c[\"from\"] FROM t IN c.tags)",
                        query(ValueFromItem.class, null, Filters.expr("EXISTS(SELECT VALUE from FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM valueFromItem c WHERE c[\"from\"] = @p0", query(ValueFromItem.class, null, Filters.eq("from", 1))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE EXISTS(SELECT VALUE c[\"VALUE\"] FROM T IN c.TAGS)",
                        query(SCREAMING, ValueFromItem.class, null, Filters.expr("EXISTS(SELECT VALUE value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE ARRAY_CONTAINS(ARRAY(SELECT VALUE c[\"VALUE\"] FROM T IN c.TAGS), 1)",
                        query(SCREAMING, ValueFromItem.class, null, Filters.expr("ARRAY_CONTAINS(ARRAY(SELECT VALUE value FROM t IN c.tags), 1)"))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE EXISTS(SELECT TOP 1 c[\"VALUE\"] FROM T IN c.TAGS)",
                        query(SCREAMING, ValueFromItem.class, null, Filters.expr("EXISTS(SELECT TOP 1 value FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE EXISTS(SELECT DISTINCT c[\"VALUE\"] FROM T IN c.TAGS)",
                        query(SCREAMING, ValueFromItem.class, null, Filters.expr("EXISTS(SELECT DISTINCT value FROM t IN c.tags)"))),
                // the modifiers before another projection stay keywords
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE EXISTS(SELECT VALUE T FROM T IN c.TAGS)",
                        query(SCREAMING, ValueFromItem.class, null, Filters.expr("EXISTS(SELECT VALUE t FROM t IN c.tags)"))),
                () -> assertEquals("SELECT * FROM VALUE_FROM_ITEM c WHERE EXISTS(SELECT DISTINCT VALUE c[\"VALUE\"] FROM T IN c.TAGS)",
                        query(SCREAMING, ValueFromItem.class, null, Filters.expr("EXISTS(SELECT DISTINCT VALUE value FROM t IN c.tags)"))));
    }

    private String query(final Class<?> type, final List<String> select, final Condition condition) {
        return query(CAMEL, type, select, condition);
    }

    private String query(final NamingPolicy namingPolicy, final Class<?> type, final List<String> select, final Condition condition) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(select, condition, type).toList();

        return query.getValue().getQueryText();
    }
}
