/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Address;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Holder;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Root;

/**
 * Fix round 2026-12-16c: BigQuery STRUCT conversion of a bean with an open bounded position ({@code Box<List<Long>, ?>} of
 * {@code Box<A, B extends A>}; {@code Outer<Address>.In<?>} of {@code In<B extends T>}) converts its value to the bound.
 */
class BigQueryBoundedBeanFix1216cTest {

    @Test
    void structConvertsTheOpenBoundedPositionToTheSuppliedArgument() {
        final FieldList fields = FieldList
                .of(Field
                        .newBuilder("box", StandardSQLTypeName.STRUCT, Field.newBuilder("key", StandardSQLTypeName.STRING).setMode(Field.Mode.REPEATED).build(),
                                Field.newBuilder("value", StandardSQLTypeName.STRING).setMode(Field.Mode.REPEATED).build())
                        .build());
        final FieldValue struct = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(List.of(repeated("11"), repeated("12"))));

        final Holder holder = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(struct), fields), Holder.class);

        assertAll(() -> assertEquals(List.of(11L), holder.box.key), () -> assertEquals(List.of(12L), holder.box.value));
    }

    @Test
    void structResolvesTheOpenPositionOfAnInnerBeanWithTheEnclosingArgument() {
        final Field child = Field.newBuilder("child", StandardSQLTypeName.STRUCT, Field.of("zipCodeSaved", StandardSQLTypeName.STRING)).build();
        final FieldList fields = FieldList.of(Field.newBuilder("inner", StandardSQLTypeName.STRUCT, child).build());
        final FieldValue childValue = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(List.of(cell("02134"))));
        final FieldValue inner = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(List.of(childValue)));

        final Root root = BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(inner), fields), Root.class);

        assertEquals("02134", assertInstanceOf(Address.class, root.inner.child).zip);
    }

    private static FieldValue repeated(final String value) {
        return FieldValue.of(FieldValue.Attribute.REPEATED, FieldValueList.of(List.of(cell(value))));
    }

    private static FieldValue cell(final String value) {
        return FieldValue.of(FieldValue.Attribute.PRIMITIVE, value);
    }
}
