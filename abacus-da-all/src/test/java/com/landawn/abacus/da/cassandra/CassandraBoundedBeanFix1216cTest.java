/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.type.DataTypes;
import com.datastax.oss.driver.api.core.type.UserDefinedType;
import com.datastax.oss.driver.internal.core.type.UserDefinedTypeBuilder;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.BoundedList;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.Holder;

/**
 * Fix round 2026-12-16c: a UDT read into a bean with an open bounded position ({@code Box<List<Long>, ?>} of
 * {@code Box<A, B extends A>}) converts the value of that position to the supplied {@code List<Long>}.
 */
class CassandraBoundedBeanFix1216cTest {

    @Test
    void standaloneCodecRetainsTheBoundOnARawClass() {
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("bounded"))
                .withField(CqlIdentifier.fromInternal("value"), DataTypes.listOf(DataTypes.TEXT))
                .build();

        assertEquals(List.of(12L), CassandraExecutor.UDTCodec.create(udt, BoundedList.class).deserialize(udt.newValue(List.of("12"))).value);
    }

    @Test
    void udtConvertsTheOpenBoundedPositionToTheSuppliedArgument() {
        final UserDefinedType udt = new UserDefinedTypeBuilder(CqlIdentifier.fromInternal("ks"), CqlIdentifier.fromInternal("box"))
                .withField(CqlIdentifier.fromInternal("key"), DataTypes.listOf(DataTypes.TEXT))
                .withField(CqlIdentifier.fromInternal("value"), DataTypes.listOf(DataTypes.TEXT))
                .build();

        final ColumnDefinitions definitions = mock(ColumnDefinitions.class);
        final ColumnDefinition column = mock(ColumnDefinition.class);
        when(definitions.size()).thenReturn(1);
        when(definitions.get(0)).thenReturn(column);
        when(column.getName()).thenReturn(CqlIdentifier.fromInternal("box"));
        when(column.getType()).thenReturn(udt);

        final Row row = mock(Row.class);
        when(row.getColumnDefinitions()).thenReturn(definitions);
        when(row.getObject(0)).thenReturn(udt.newValue(List.of("11"), List.of("12")));

        final Holder holder = CassandraExecutor.toEntity(row, Holder.class);

        assertAll(() -> assertEquals(List.of(11L), holder.box.key), () -> assertEquals(List.of(12L), holder.box.value));
    }
}
