package com.landawn.abacus.da.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import com.datastax.oss.driver.api.core.ConsistencyLevel;
import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.cassandra.CassandraExecutor.StatementSettings;

public class StatementSettingsTest extends TestBase {

    @Test
    public void test_StatementSettings_defaultsAreNull() {
        final StatementSettings settings = new StatementSettings();
        assertNull(settings.consistency());
        assertNull(settings.serialConsistency());
        assertNull(settings.fetchSize());
        assertNull(settings.timeout());
        assertNull(settings.traceQuery());
    }

    @Test
    public void test_StatementSettings_allArgsConstructorAndBuilder() {
        final Duration d = Duration.ofSeconds(15);
        final StatementSettings s1 = new StatementSettings(ConsistencyLevel.QUORUM, ConsistencyLevel.LOCAL_SERIAL, 250, d, Boolean.TRUE);
        assertEquals(ConsistencyLevel.QUORUM, s1.consistency());
        assertEquals(ConsistencyLevel.LOCAL_SERIAL, s1.serialConsistency());
        assertEquals(250, s1.fetchSize().intValue());
        assertEquals(d, s1.timeout());
        assertTrue(s1.traceQuery());

        final StatementSettings s2 = StatementSettings.builder()
                .consistency(ConsistencyLevel.ONE)
                .serialConsistency(ConsistencyLevel.SERIAL)
                .fetchSize(99)
                .timeout(Duration.ofMillis(500))
                .traceQuery(Boolean.FALSE)
                .build();
        assertEquals(ConsistencyLevel.ONE, s2.consistency());
        assertEquals(ConsistencyLevel.SERIAL, s2.serialConsistency());
        assertEquals(99, s2.fetchSize().intValue());
        assertEquals(Duration.ofMillis(500), s2.timeout());
        assertFalse(s2.traceQuery());
    }

    @Test
    public void test_StatementSettings_fluentSetters_returnSelf() {
        final StatementSettings s = new StatementSettings();
        assertSame(s, s.consistency(ConsistencyLevel.ONE));
        assertSame(s, s.serialConsistency(ConsistencyLevel.SERIAL));
        assertSame(s, s.fetchSize(10));
        assertSame(s, s.timeout(Duration.ofSeconds(1)));
        assertSame(s, s.traceQuery(Boolean.TRUE));
        assertEquals(ConsistencyLevel.ONE, s.consistency());
        assertEquals(10, s.fetchSize().intValue());
    }

    @Test
    public void test_StatementSettings_equalsAndHashCode() {
        final Duration d = Duration.ofSeconds(5);
        final StatementSettings a = new StatementSettings(ConsistencyLevel.ONE, ConsistencyLevel.SERIAL, 5, d, Boolean.TRUE);
        final StatementSettings b = new StatementSettings(ConsistencyLevel.ONE, ConsistencyLevel.SERIAL, 5, d, Boolean.TRUE);
        final StatementSettings c = new StatementSettings(ConsistencyLevel.TWO, ConsistencyLevel.SERIAL, 5, d, Boolean.TRUE);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertFalse(a.equals(c));
    }

    @Test
    public void test_StatementSettings_toString_containsValues() {
        final StatementSettings s = new StatementSettings();
        s.fetchSize(123);
        final String str = s.toString();
        assertNotNull(str);
        assertTrue(str.contains("123"));
    }
}
