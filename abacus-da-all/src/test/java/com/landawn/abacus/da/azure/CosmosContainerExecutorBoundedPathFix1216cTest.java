/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.azure;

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
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Root;
import com.landawn.abacus.da.MockitoTestBase;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.util.NamingPolicy;

/**
 * Fix round 2026-12-16c: a query path through an inner bean whose open bounded position takes its bound from the enclosing
 * type ({@code Outer<Address>.In<?>} with {@code In<B extends T>}) uses the {@code @Column} name of the bound's property.
 */
public class CosmosContainerExecutorBoundedPathFix1216cTest extends MockitoTestBase {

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

    /** Before the fix the bound of B fell back to Object and the rest of the path was rendered by name: c.inner.child.zip. */
    @Test
    public void testFilterThroughAnInnerBeanBoundByItsEnclosingTypeUsesTheColumnName() {
        new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE).streamItems(null, Filters.eq("inner.child.zip", "02134"), Root.class).toList();

        assertEquals("SELECT * FROM root c WHERE c.inner.child.zipCodeSaved = @p0", query.getValue().getQueryText());
    }

    @Test
    public void testSelectionThroughAnInnerBeanBoundByItsEnclosingTypeUsesTheColumnName() {
        new CosmosContainerExecutor(container, NamingPolicy.CAMEL_CASE).streamItems(List.of("inner.child.zip"), null, Root.class).toList();

        assertEquals("SELECT VALUE { \"inner.child.zip\": c.inner.child.zipCodeSaved } FROM root c", query.getValue().getQueryText());
    }
}
