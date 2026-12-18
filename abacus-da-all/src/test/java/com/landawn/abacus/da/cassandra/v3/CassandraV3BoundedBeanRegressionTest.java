/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.cassandra.v3;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.datastax.driver.core.DataType;
import com.datastax.driver.core.UserType;
import com.landawn.abacus.da.ContainerTypesDecodeFix1216cTest.BoundedList;

@SuppressWarnings("deprecation")
class CassandraV3BoundedBeanRegressionTest {

    @Test
    void standaloneCodecRetainsTheBoundOnARawClass() {
        final UserType udt = CassandraBindingTestSupport.userType(CassandraBindingTestSupport.REGISTRY, "bounded", "value", DataType.list(DataType.text()));
        final var value = udt.newValue().setList(0, List.of("12"), String.class);

        assertEquals(List.of(12L), CassandraExecutor.UDTCodec.create(udt, BoundedList.class).deserialize(value).value);
    }
}
