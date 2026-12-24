package com.landawn.abacus.da.azure;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.SqlQuerySpec;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.NamingPolicy;

/**
 * The names in a sub-query written in a raw expression: one qualified with {@code c} is a property of the item, any other is a
 * keyword or an alias of the sub-query and only follows the naming policy.
 */
public class CosmosRawSubQueryNamesTest extends MockitoTestBase {

    private static final NamingPolicy CAMEL = NamingPolicy.CAMEL_CASE;
    private static final NamingPolicy SNAKE = NamingPolicy.SNAKE_CASE;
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
        when(container.queryItems(query.capture(), any(), any())).thenReturn(rows);
    }

    @Test
    public void onlyQualifiedNamesAreProperties() {
        final String qualified = "EXISTS(SELECT VALUE t FROM t IN c.pastJobs WHERE t = c.firstName)";
        final String unqualified = "EXISTS(SELECT VALUE t FROM t IN pastJobs WHERE t = firstName)";

        assertAll(() -> assertEquals("EXISTS(SELECT value t FROM t IN c.pastJobs WHERE t = c.fn)", where(CAMEL, Person.class, qualified)),
                () -> assertEquals("EXISTS(SELECT value t FROM t IN c.past_jobs WHERE t = c.fn)", where(SNAKE, Person.class, qualified)),
                () -> assertEquals("EXISTS(SELECT VALUE T FROM T IN c.PAST_JOBS WHERE T = c.fn)", where(SCREAMING, Person.class, qualified)),
                // no alias and no @Column name
                () -> assertEquals("EXISTS(SELECT value t FROM t IN pastJobs WHERE t = firstName)", where(CAMEL, Person.class, unqualified)),
                () -> assertEquals("EXISTS(SELECT value t FROM t IN past_jobs WHERE t = first_name)", where(SNAKE, Person.class, unqualified)),
                () -> assertEquals("EXISTS(SELECT VALUE T FROM T IN PAST_JOBS WHERE T = FIRST_NAME)", where(SCREAMING, Person.class, unqualified)),
                // outside the sub-query an unqualified name is still the property
                () -> assertEquals("ARRAY_LENGTH(ARRAY(SELECT value t FROM t IN c.past_jobs)) > 1 AND c.fn = 'x'",
                        where(SNAKE, Person.class, "ARRAY_LENGTH(ARRAY(SELECT VALUE t FROM t IN c.pastJobs)) > 1 AND firstName = 'x'")));
    }

    @Test
    public void aliasNamedLikeAPropertyIsNoProperty() {
        assertAll(
                () -> assertEquals("EXISTS(SELECT value firstName FROM firstName IN c.pastJobs WHERE firstName = c.fn)",
                        where(CAMEL, Person.class, "EXISTS(SELECT VALUE firstName FROM firstName IN c.pastJobs WHERE firstName = c.firstName)")),
                // with an array literal the query is read side by side with the text as written, by the same rule
                () -> assertEquals("[c.fn] = c.past_jobs AND EXISTS(SELECT value first_name FROM first_name IN c.past_jobs WHERE first_name = c.fn)",
                        where(SNAKE, Person.class,
                                "[firstName] = pastJobs AND EXISTS(SELECT VALUE firstName FROM firstName IN c.pastJobs WHERE firstName = c.firstName)")));
    }

    @Test
    public void namesInNestedSubQueriesFollowTheSameRule() {
        assertEquals("EXISTS(SELECT value t FROM t IN c.past_jobs WHERE EXISTS(SELECT value j FROM j IN c.past_jobs WHERE j != c.fn AND j != first_name))",
                where(SNAKE, Person.class, "EXISTS(SELECT VALUE t FROM t IN c.pastJobs WHERE EXISTS(SELECT VALUE j FROM j IN c.pastJobs"
                        + " WHERE j != c.firstName AND j != firstName))"));
    }

    /** {@code FROM c} in the sub-query declares {@code c} anew, so the entity's {@code @Column} names do not apply after it. */
    @Test
    public void ownSourceNamedLikeTheItemHidesTheColumnNames() {
        assertAll(
                () -> assertEquals("EXISTS(SELECT value 1 FROM c WHERE c.first_name = 'x')",
                        where(SNAKE, Person.class, "EXISTS(SELECT VALUE 1 FROM c WHERE c.firstName = 'x')")),
                () -> assertEquals("[c.id] = [1] AND EXISTS(SELECT value 1 FROM c WHERE c.first_name = 'x')",
                        where(SNAKE, Person.class, "[id] = [1] AND EXISTS(SELECT VALUE 1 FROM c WHERE c.firstName = 'x')")));
    }

    /**
     * Regression: for an entity with a column named like a keyword, a plain sub-query was rejected ("Cannot send the sub-query ... as
     * written") once the SQL builder no longer mapped its keywords: the check still expected them to be mapped.
     */
    @Test
    public void keywordNamedLikeAColumnIsNotRejected() {
        for (final String subQuery : List.of("EXISTS(SELECT VALUE t FROM t IN c.tags)", "EXISTS(select VALUE t from t IN c.tags)",
                "EXISTS(Select Value t From t In c.tags)")) {
            assertAll(subQuery, () -> assertEquals("exists(select value t from t in c.tags)", where(CAMEL, KeywordColumns.class, subQuery).toLowerCase()),
                    () -> assertEquals("exists(select value t from t in c.tags)", where(SNAKE, KeywordColumns.class, subQuery).toLowerCase()),
                    () -> assertEquals("EXISTS(SELECT VALUE T FROM T IN C.TAGS)", where(SCREAMING, KeywordColumns.class, subQuery).toUpperCase()),
                    () -> assertEquals("c[\"value\"] = 1 and exists(select value t from t in c.tags)",
                            where(CAMEL, KeywordColumns.class, "VALUE = 1 AND " + subQuery).toLowerCase()));
        }
    }

    /**
     * The SQL builder reads an array literal as a quoted name up to the first {@code ]} that is not doubled. Where that hides a
     * {@code (}, it takes the rest of the sub-query for text outside it and maps the keywords in it as the properties named like them
     * ({@code c["from"] t c["in"] c.tags}, a syntax error). They are written back.
     */
    @Test
    public void keywordsStayKeywordsWhereAnArrayLiteralHidesAParenthesis() {
        assertAll(
                // in the sub-query
                () -> assertEquals("EXISTS(SELECT [f(c.tags[0])] from t in c.tags where t = c[\"value\"] order by t)",
                        where(CAMEL, Keywords.class, "EXISTS(SELECT [f(c.tags[0])] from t in c.tags where t = c.value order by t)")),
                // before it: "]]" does not end the quoted name
                () -> assertEquals("[[c.id]] = c.tags AND EXISTS(select [f(1)] from t in c.tags where t = value order by t)",
                        where(CAMEL, Keywords.class, "[[id]] = tags AND EXISTS(select [f(1)] from t in c.tags where t = value order by t)")),
                // around it
                () -> assertEquals("[ARRAY(select t[0] from t in tags where t = value)] = c[\"from\"]",
                        where(CAMEL, Keywords.class, "[ARRAY(select t[0] from t in tags where t = value)] = from")));
    }

    /** A selected expression follows the same rule, and its text as selected stays the result key. */
    @Test
    public void selectedExpressionFollowsTheSameRule() {
        final String selected = "ARRAY(SELECT [f(c.tags[0])] from t in c.tags where t = from)";

        new CosmosContainerExecutor(container, CAMEL).streamItems(List.of("from", selected), null, Keywords.class).toList();

        assertEquals("SELECT VALUE { \"from\": c[\"from\"], \"" + selected + "\": " + selected + " } FROM keywords c", query.getValue().getQueryText());
    }

    /** A property named {@code select} at the start of a parenthesis opens no sub-query if a subscript follows it. */
    @Test
    public void propertyNamedSelectOpensNoSubQuery() {
        assertAll(() -> assertEquals("(c[\"select\"][0] ? 'x' : c.fn) = [c.id]", where(CAMEL, Keywords.class, "(select[0] ? 'x' : firstName) = [id]")),
                () -> assertEquals("(c[\"select\"] = 1 OR c.fn = 'x') AND [c.id] = c.tags",
                        where(CAMEL, Keywords.class, "(c.select = 1 OR firstName = 'x') AND [id] = tags")));
    }

    private String where(final NamingPolicy namingPolicy, final Class<?> type, final String expression) {
        new CosmosContainerExecutor(container, namingPolicy).streamItems(Filters.expr(expression), type).toList();

        final String text = query.getValue().getQueryText();

        return text.substring(text.indexOf(" c WHERE ") + " c WHERE ".length());
    }

    public static class Person {
        public String id;
        @Column("fn")
        public String firstName;
        public List<String> pastJobs;
    }

    public static class KeywordColumns {
        public String id;
        @Column("SELECT")
        public String s;
        @Column("VALUE")
        public String v;
        @Column("FROM")
        public String f;
        @Column("IN")
        public String i;
        public List<String> tags;
    }

    public static class Keywords {
        public String id;
        @Column("fn")
        public String firstName;
        public String select;
        public String value;
        public String from;
        public String in;
        public String where;
        public String order;
        public String by;
        public List<String> tags;
    }
}
