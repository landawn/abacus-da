/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase.annotation;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.hadoop.hbase.client.Consistency;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.IsolationLevel;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.security.access.Permission;
import org.apache.hadoop.hbase.security.visibility.Authorizations;
import org.apache.hadoop.hbase.security.visibility.CellVisibility;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.da.hbase.AnyAppend;
import com.landawn.abacus.da.hbase.AnyDelete;
import com.landawn.abacus.da.hbase.AnyGet;
import com.landawn.abacus.da.hbase.AnyIncrement;
import com.landawn.abacus.da.hbase.AnyPut;
import com.landawn.abacus.da.hbase.AnyScan;

/**
 * Verifies fluent method chaining on {@code Any*} builders from outside package {@code com.landawn.abacus.da.hbase}.
 *
 * <p>Chaining itself also worked before the explicit covariant overrides existed, because javac already synthesises
 * public bridge methods on the public subclasses for setters inherited from the package-private bases. What the overrides
 * add is a public, non-bridge method whose declared return type is the concrete builder class (visible to Javadoc, IDEs
 * and reflection); {@link #testInheritedFluentSettersDeclareConcreteReturnType()} checks exactly that.</p>
 */
public class HBaseFluentSubclassChainingTest extends TestBase {

    @Test
    public void testCrossPackageFluentChainingOnQueries() {
        final AnyGet get = AnyGet.of("row1")
                .setId("g1")
                .setAttribute("a", Bytes.toBytes("v"))
                .setAuthorizations(new Authorizations("PUBLIC"))
                .setConsistency(Consistency.STRONG)
                .setReplicaId(0)
                .setIsolationLevel(IsolationLevel.READ_COMMITTED)
                .setCacheBlocks(true)
                .setLoadColumnFamiliesOnDemand(true)
                .addColumn("cf", "q");
        assertSame(get, get.setPriority(1));
        assertEquals("g1", get.getId());
        assertTrue(get.getCacheBlocks());

        final AnyScan scan = AnyScan.create()
                .setId("s1")
                .setAttribute("a", Bytes.toBytes("v"))
                .setAuthorizations(new Authorizations("PUBLIC"))
                .setConsistency(Consistency.TIMELINE)
                .setReplicaId(1)
                .setIsolationLevel(IsolationLevel.READ_UNCOMMITTED)
                .setCacheBlocks(false)
                .setLoadColumnFamiliesOnDemand(false)
                .withStartRow("a")
                .withStopRow("z");
        assertSame(scan, scan.setPriority(2));
        assertEquals("s1", scan.getId());
    }

    @Test
    public void testCrossPackageFluentChainingOnMutations() {
        final AnyPut put = AnyPut.of("row1")
                .setId("p1")
                .setAttribute("a", Bytes.toBytes("v"))
                .setDurability(Durability.SKIP_WAL)
                .setTTL(5000L)
                .setCellVisibility(new CellVisibility("PUBLIC"))
                .addColumn("cf", "q", "val");
        assertSame(put, put.setPriority(1));
        assertEquals(5000L, put.getTTL());

        final AnyDelete del = AnyDelete.of("row1")
                .setId("d1")
                .setAttribute("a", Bytes.toBytes("v"))
                .setDurability(Durability.ASYNC_WAL)
                .setCellVisibility(new CellVisibility("PUBLIC"))
                .addColumn("cf", "q");
        assertSame(del, del.setPriority(1));
        assertEquals(Durability.ASYNC_WAL, del.getDurability());

        final AnyAppend append = AnyAppend.of("row1")
                .setId("ap1")
                .setAttribute("a", Bytes.toBytes("v"))
                .setDurability(Durability.SYNC_WAL)
                .setTTL(3000L)
                .setCellVisibility(new CellVisibility("PUBLIC"))
                .setReturnResults(true)
                .addColumn("cf", "q", "tail");
        assertSame(append, append.setPriority(1));
        assertTrue(append.isReturnResults());

        final AnyIncrement inc = AnyIncrement.of("row1")
                .setId("in1")
                .setAttribute("a", Bytes.toBytes("v"))
                .setDurability(Durability.FSYNC_WAL)
                .setTTL(2000L)
                .setCellVisibility(new CellVisibility("PUBLIC"))
                .setReturnResults(false)
                .addColumn("cf", "counter", 1L);
        assertSame(inc, inc.setPriority(1));
        assertEquals(2000L, inc.getTTL());
    }

    @Test
    public void metadataSettersKeepTheConcreteMutationAndStoreTheSuppliedValues() {
        final List<UUID> clusters = List.of(new UUID(1, 2), new UUID(3, 4));
        final AnyAppend append = AnyAppend.of("row");
        final AnyIncrement increment = AnyIncrement.of("row");
        final AnyDelete delete = AnyDelete.of("row");

        assertSame(append, append.setAttribute("trace", "abc").setClusterIds(clusters));
        assertSame(increment, increment.setAttribute("trace", "abc").setClusterIds(clusters));
        assertSame(delete, delete.setAttribute("trace", "abc").setClusterIds(clusters));
        assertArrayEquals(Bytes.toBytes("abc"), append.getAttribute("trace"));
        assertArrayEquals(Bytes.toBytes("abc"), increment.getAttribute("trace"));
        assertArrayEquals(Bytes.toBytes("abc"), delete.getAttribute("trace"));
        assertEquals(clusters, append.getClusterIds());
        assertEquals(clusters, increment.getClusterIds());
        assertEquals(clusters, delete.getClusterIds());
        assertThrows(UnsupportedOperationException.class, () -> delete.setTTL(1000));
    }

    @Test
    public void singleAndMultiUserAclsMatchTheDriverEncoding() {
        final Permission read = new Permission(Permission.Action.READ);
        final Map<String, Permission> permissions = Map.of("alice", read, "bob", new Permission(Permission.Action.WRITE));
        final AnyScan scan = AnyScan.create();
        final AnyAppend append = AnyAppend.of("row");
        final AnyIncrement increment = AnyIncrement.of("row");
        final AnyDelete delete = AnyDelete.of("row");

        final byte[] single = new Scan().setACL("alice", read).getACL();
        assertArrayEquals(single, scan.setACL("alice", read).getACL());
        assertArrayEquals(single, append.setACL("alice", read).getACL());
        assertArrayEquals(single, increment.setACL("alice", read).getACL());
        assertArrayEquals(single, delete.setACL("alice", read).getACL());

        final byte[] multiple = new Scan().setACL(permissions).getACL();
        assertArrayEquals(multiple, scan.setACL(permissions).getACL());
        assertArrayEquals(multiple, append.setACL(permissions).getACL());
        assertArrayEquals(multiple, increment.setACL(permissions).getACL());
        assertArrayEquals(multiple, delete.setACL(permissions).getACL());
    }

    @Test
    public void testInheritedFluentSettersDeclareConcreteReturnType() throws Exception {
        final Class<?>[] queryClasses = { AnyGet.class, AnyScan.class };

        for (final Class<?> cls : queryClasses) {
            assertConcreteReturnType(cls, "setId", String.class);
            assertConcreteReturnType(cls, "setAttribute", String.class, byte[].class);
            assertConcreteReturnType(cls, "setAttribute", String.class, Object.class);
            assertConcreteReturnType(cls, "setPriority", int.class);
            assertConcreteReturnType(cls, "setACL", String.class, Permission.class);
            assertConcreteReturnType(cls, "setACL", Map.class);
            assertConcreteReturnType(cls, "setAuthorizations", Authorizations.class);
            assertConcreteReturnType(cls, "setConsistency", Consistency.class);
            assertConcreteReturnType(cls, "setReplicaId", int.class);
            assertConcreteReturnType(cls, "setIsolationLevel", IsolationLevel.class);
            assertConcreteReturnType(cls, "setLoadColumnFamiliesOnDemand", boolean.class);
            assertConcreteReturnType(cls, "setQueryMetricsEnabled", boolean.class);
            assertConcreteReturnType(cls, "setColumnFamilyTimeRange", String.class, long.class, long.class);
            assertConcreteReturnType(cls, "setColumnFamilyTimeRange", byte[].class, long.class, long.class);
            assertConcreteReturnType(cls, "setFilter", Filter.class);
        }

        final Class<?>[] mutationClasses = { AnyPut.class, AnyDelete.class, AnyAppend.class, AnyIncrement.class };

        for (final Class<?> cls : mutationClasses) {
            assertConcreteReturnType(cls, "setId", String.class);
            assertConcreteReturnType(cls, "setAttribute", String.class, byte[].class);
            assertConcreteReturnType(cls, "setAttribute", String.class, Object.class);
            assertConcreteReturnType(cls, "setPriority", int.class);
            assertConcreteReturnType(cls, "setACL", String.class, Permission.class);
            assertConcreteReturnType(cls, "setACL", Map.class);
            assertConcreteReturnType(cls, "setDurability", Durability.class);
            assertConcreteReturnType(cls, "setTimestamp", long.class);
            assertConcreteReturnType(cls, "setClusterIds", List.class);
            assertConcreteReturnType(cls, "setCellVisibility", CellVisibility.class);
            assertConcreteReturnType(cls, "setTTL", long.class);
        }
    }

    /**
     * Exhaustive guard for the list above: every public fluent setter a public {@code Any*} builder inherits from a
     * package-private base (seen through reflection as a method whose return type is an {@code Any*} supertype of the builder)
     * must have a covariant override returning the builder itself, so a setter added to a base later without its overrides
     * fails here instead of silently surfacing only as a bridge.
     */
    @Test
    public void testEveryInheritedFluentSetterHasCovariantOverride() throws Exception {
        final Class<?>[] classes = { AnyGet.class, AnyScan.class, AnyPut.class, AnyDelete.class, AnyAppend.class, AnyIncrement.class };
        int checked = 0;

        for (final Class<?> cls : classes) {
            for (final Method m : cls.getMethods()) {
                final Class<?> rt = m.getReturnType();

                if (!Modifier.isStatic(m.getModifiers()) && rt != cls && rt.isAssignableFrom(cls)
                        && rt.getName().startsWith("com.landawn.abacus.da.hbase.Any")) {
                    assertConcreteReturnType(cls, m.getName(), m.getParameterTypes());
                    checked++;
                }
            }
        }

        // the bridges of setFilter, setColumnFamilyTimeRange x2, setId, setAttribute, setPriority... must have been seen
        final int total = checked;
        assertTrue(total > 30, () -> "only " + total + " inherited fluent setters found");
    }

    private static void assertConcreteReturnType(final Class<?> cls, final String name, final Class<?>... paramTypes) throws NoSuchMethodException {
        // getMethod prefers the most specific return type, so before the covariant overrides existed it returned the
        // javac-synthesised public bridge whose return type is the erased package-private base class.
        final Method m = cls.getMethod(name, paramTypes);
        assertEquals(cls, m.getReturnType(), () -> cls.getSimpleName() + "." + name + " declared return type");
        assertEquals(cls, m.getDeclaringClass(), () -> cls.getSimpleName() + "." + name + " declaring class");
        assertFalse(m.isBridge(), () -> cls.getSimpleName() + "." + name + " must not be a bridge");
        assertFalse(m.isSynthetic(), () -> cls.getSimpleName() + "." + name + " must not be synthetic");
    }
}
