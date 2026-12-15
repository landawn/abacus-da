package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;

/**
 * A named marker written with a space after its {@code ':'} is rejected with a message that says how to write it, and the bind
 * and UDT-field messages name a value of a JDK-internal collection class by its public interface.
 */
public class CassandraFindings20261214Test {

    /** {@code ": k"} is rejected, and the message tells to write the name right after the ':' (it only said the name was empty). */
    @Test
    public void markerWithASpaceAfterTheColon_isRejectedWithAHint() {
        for (final String cql : List.of("SELECT * FROM t WHERE id = : k", "SELECT * FROM t WHERE id = :\tk AND b = 1",
                "SELECT * FROM t WHERE id IN (: a, : b)")) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ParsedCql.parse(cql), cql);
            assertTrue(e.getMessage().contains("Parameter name cannot be empty"), e.getMessage());
            assertTrue(e.getMessage().contains("write the name right after the ':'"), e.getMessage());
        }

        assertEquals(1, ParsedCql.parse("SELECT * FROM t WHERE id = :k").parameterCount());
    }

    /** A value of a JDK collection class that is not public is named by its interface ("List12" told nothing). */
    @Test
    public void valueClassName_namesInternalJdkCollectionsByTheirInterface() {
        assertEquals("List", CassandraExecutorBase.valueClassName(List.of(1, 2)));
        assertEquals("List", CassandraExecutorBase.valueClassName(Collections.unmodifiableList(new ArrayList<>())));
        assertEquals("Set", CassandraExecutorBase.valueClassName(Set.of(1)));
        assertEquals("Map", CassandraExecutorBase.valueClassName(Map.of("a", 1)));
        assertEquals("Collection", CassandraExecutorBase.valueClassName(Map.of("a", 1).values()));

        // public classes keep their own simple name
        assertEquals("ArrayList", CassandraExecutorBase.valueClassName(new ArrayList<>()));
        assertEquals("String", CassandraExecutorBase.valueClassName("x"));
        assertEquals("Integer", CassandraExecutorBase.valueClassName(1));
    }
}
