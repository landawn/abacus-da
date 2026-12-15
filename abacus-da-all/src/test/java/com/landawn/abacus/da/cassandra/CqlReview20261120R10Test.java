/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static com.landawn.abacus.da.cassandra.CqlBuilder.Dsl.PSC;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.SqlDialect;
import com.landawn.abacus.query.condition.SqlExpression;
import com.landawn.abacus.util.ImmutableList;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.Tuple;

/**
 * Regression tests for a 2026-11-20 review of {@link CqlBuilder}: the dialect check of the protected
 * constructor versus the pre-validated {@code Dsl} builders, the documented raw-text rejections and select-modifier rendering,
 * the canonical-key exclusion of {@code set(Class)}/{@code set(bean)}, and {@code toSubQuery()} on a closed builder.
 */
public class CqlReview20261120R10Test {

    /**
     * Guard: builders handed out by a {@code Dsl} skip re-validating its dialect (validated once when the
     * {@code Dsl} was created), which is not observable except as speed; the protected constructor, the only other way to
     * create a builder, still rejects a backtick or relational-product dialect, and a {@code Dsl} for an accepted product
     * builds as before.
     */
    @Test
    public void testProtectedConstructorStillValidatesWhileDslBuildersWork() {
        final SqlDialect h2 = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of("H2")).build();
        final SqlDialect backtick = SqlDialect.builder().identifierQuote(SqlDialect.IdentifierQuote.BACKTICK).build();

        assertThrows(IllegalArgumentException.class, () -> new CqlBuilder(h2) {
        });
        assertThrows(IllegalArgumentException.class, () -> new CqlBuilder(backtick) {
        });
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(h2));
        assertThrows(IllegalArgumentException.class, () -> CqlBuilder.Dsl.forDialect(backtick));

        // RAW_SQL named explicitly: since abacus-query 4.10.1 the builder's default is PARAMETERIZED_SQL.
        final SqlDialect scylla = SqlDialect.builder().productInfo(SqlDialect.ProductInfo.of("ScyllaDB-h2c")).sqlPolicy(SqlDialect.SqlPolicy.RAW_SQL).build();
        final CqlBuilder.Dsl dsl = CqlBuilder.Dsl.forDialect(scylla);

        for (int i = 0; i < 3; i++) {
            assertEquals("SELECT a FROM t WHERE b = 1", dsl.select("a").from("t").where(Filters.eq("b", 1)).build().query());
        }
    }

    /**
     * Guards for the corrected class documentation: {@code toSubQuery()} is unsupported; raw expressions, appended
     * sort lists, {@code SqlExpression} values and column expressions reject a {@code ;} (a trailing one included), and a
     * select modifier set before {@code from(...)} is rendered like a {@code where(String)} expression (comments dropped,
     * identifiers normalized) while one set after it is inserted as written.
     */
    @Test
    public void testDocumentedRawTextRulesAndSelectModifierRendering() {
        assertThrows(UnsupportedOperationException.class, () -> PSC.select("a").from("t").toSubQuery());

        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where("a = 1;"));
        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where("a = 1 ;"));
        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(Filters.expr("a = 1;")));
        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where(Filters.expr("a = 'x")));
        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").where("/* only */"));
        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").append(Filters.orderBy("a;")));
        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").orderBy("a;"));
        assertThrows(IllegalArgumentException.class, () -> PSC.select("a").from("t").orderBy("a /* c */"));
        assertThrows(IllegalArgumentException.class, () -> PSC.select("a;").from("t"));
        assertThrows(IllegalArgumentException.class, () -> PSC.update("t").set(Map.of("a", SqlExpression.of("b + 1;"))).where(Filters.eq("id", 1)));

        assertEquals("SELECT a FROM t ORDER BY a", PSC.select("a").from("t").append(Filters.orderBy("a /* c */")).build().query().trim());

        assertEquals("SELECT json a FROM t", PSC.select("a").selectModifier("JSON").from("t").build().query());
        assertEquals("SELECT JSON a FROM t", PSC.select("a").from("t").selectModifier("JSON").build().query());
        assertEquals("SELECT DISTINCT a FROM t", PSC.select("a").selectModifier("DISTINCT /* c */").from("t").build().query().replace("  ", " "));
        assertEquals("SELECT DISTINCT /* c */ a FROM t", PSC.select("a").from("t").selectModifier("DISTINCT /* c */").build().query());
    }

    public static class AcronymKeyEntity {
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

    /**
     * A key in the registry under a spelling that is not its property name ({@code "url"} for the property {@code URL} of
     * {@code getURL()}; {@code registerKeys(["URL"])} stored that method-derived spelling with abacus-common before 8.3.5 and
     * stores the property name now, so the test puts it into the key registry itself) is excluded from {@code set(Class)} and
     * {@code set(bean)} under its canonical property name ({@code URL}) as well. The earlier code rendered
     * {@code SET url = ?, label = ?}, putting the key column into SET.
     */
    @Test
    public void testRegisteredAcronymKeyIsExcludedFromSetClassAndSetBean() {
        CassandraExecutorBase.entityKeyNamesMap.put(AcronymKeyEntity.class, Tuple.of(ImmutableList.of("url"), ImmutableSet.of("url")));

        try {
            assertEquals(List.of("url", "URL"), CassandraExecutorBase.canonicalKeyPropNames(AcronymKeyEntity.class));

            assertEquals("UPDATE acronym_key_entity SET label = ? WHERE url = ?",
                    PSC.update(AcronymKeyEntity.class).set(AcronymKeyEntity.class).where(Filters.eq("url", "u")).build().query());

            final AcronymKeyEntity entity = new AcronymKeyEntity();
            entity.setURL("u");
            entity.setLabel("l");
            assertEquals("UPDATE acronym_key_entity SET label = ? WHERE url = ?",
                    PSC.update(AcronymKeyEntity.class).set(entity).where(Filters.eq("url", "u")).build().query());
            assertEquals(List.of("l", "u"), PSC.update(AcronymKeyEntity.class).set(entity).where(Filters.eq("url", "u")).build().parameters());
        } finally {
            CassandraExecutorBase.entityKeyNamesMap.remove(AcronymKeyEntity.class);
        }
    }

    /** {@code toSubQuery()} reports a closed builder with IllegalStateException before the unsupported operation. */
    @Test
    public void testToSubQueryOnClosedBuilderThrowsIllegalStateException() {
        final CqlBuilder builder = PSC.select("a").from("t");
        builder.build();

        assertThrows(IllegalStateException.class, builder::toSubQuery);
    }
}
