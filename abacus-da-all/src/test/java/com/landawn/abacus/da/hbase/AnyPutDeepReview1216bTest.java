/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.NamingPolicy;

class AnyPutDeepReview1216bTest {

    @ColumnFamily("cf")
    public static class Account {
        @Id
        private String id;
        private String firstName;
        private String email;

        public Account() {
        }

        Account(final String id, final String firstName, final String email) {
            this.id = id;
            this.firstName = firstName;
            this.email = email;
        }

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getFirstName() {
            return firstName;
        }

        public void setFirstName(final String firstName) {
            this.firstName = firstName;
        }

        public String getEmail() {
            return email;
        }

        public void setEmail(final String email) {
            this.email = email;
        }
    }

    // A property named twice in selectPropNames (literally, or through a spelling getPropInfo resolves to the same property) is
    // still ONE property: it must write one cell, not fail the duplicate-coordinate check meant for two distinct properties.
    @Test
    void repeatedSelectedPropertyWritesOneCell() {
        final Account account = new Account("r1", "Ann", "a@x");

        for (final List<String> select : List.of(List.of("firstName", "firstName"), List.of("firstName", "first_name", "FIRST_NAME"))) {
            final AnyPut put = AnyPut.create(account, select);
            assertEquals(1, put.size(), select.toString());
            assertTrue(put.has("cf", "firstName", "Ann"), select.toString());

            final List<AnyPut> batch = AnyPut.create(List.of(account, new Account("r2", "Bob", "b@x")), select, NamingPolicy.CAMEL_CASE);
            assertEquals(1, batch.get(0).size(), select.toString());
            assertEquals(1, batch.get(1).size(), select.toString());
        }

        // The selection order of distinct properties is kept (first occurrence wins), in both selection orders.
        final AnyPut put = AnyPut.create(account, Arrays.asList("email", "firstName", "email"));
        assertEquals(2, put.size());
        assertTrue(put.has("cf", "email", "a@x"));
        assertTrue(put.has("cf", "firstName", "Ann"));
        assertEquals(List.of("email", "firstName"), qualifiers(put));
        assertEquals(List.of("firstName", "email"), qualifiers(AnyPut.create(account, Arrays.asList("firstName", "email", "firstName"))));
    }

    // A value that is not a bean is rejected with IllegalArgumentException, as documented, whether or not a selection is given
    // (the selection is resolved against the class before the bean check).
    @Test
    void nonBeanEntityIsRejectedWithIllegalArgumentException() {
        for (final Object notABean : new Object[] { "abc", 5, new int[] { 1 }, LocalDate.of(2026, 1, 1) }) {
            assertThrows(IllegalArgumentException.class, () -> AnyPut.create(notABean), notABean.toString());
            assertThrows(IllegalArgumentException.class, () -> AnyPut.create(notABean, List.of("value")), notABean.toString());
            assertThrows(IllegalArgumentException.class, () -> AnyPut.toPut(List.of(notABean)), notABean.toString());
        }
    }

    @Test
    void nullFamilyLookupsFindNothing() {
        final AnyPut put = AnyPut.of("r").addColumn("cf", "q", "v");
        assertFalse(put.has((String) null, "q"));
        assertTrue(put.get((String) null, "q").isEmpty());
        assertFalse(put.has((byte[]) null, Bytes.toBytes("q"), Bytes.toBytes("v")));
    }

    @Test
    void prefixScanBoundsFollowTheScanDirection() {
        final AnyScan scan = AnyScan.create().setStartStopRowForPrefixScan("user_");
        assertArrayEquals(Bytes.toBytes("user_"), scan.getStartRow());
        assertArrayEquals(Bytes.toBytes("user`"), scan.getStopRow());
        assertTrue(scan.includeStartRow());
        assertFalse(scan.includeStopRow());

        scan.setReversed(true);
        assertArrayEquals(Bytes.toBytes("user`"), scan.getStartRow());
        assertArrayEquals(Bytes.toBytes("user_"), scan.getStopRow());
        assertFalse(scan.includeStartRow());
        assertTrue(scan.includeStopRow());

        scan.setReversed(false);
        assertArrayEquals(Bytes.toBytes("user_"), scan.getStartRow());
        assertTrue(scan.includeStartRow());
        assertFalse(scan.includeStopRow());

        // A prefix of 0xFF bytes has no upper bound: the reversed scan starts at the open end of the table.
        final AnyScan ff = AnyScan.create().setReversed(true).setStartStopRowForPrefixScan(new byte[] { (byte) 0xFF });
        assertSame(HConstants.EMPTY_END_ROW, ff.getStartRow());
        assertTrue(ff.includeStartRow());
        assertArrayEquals(new byte[] { (byte) 0xFF }, ff.getStopRow());
        assertTrue(ff.includeStopRow());

        // An explicit bound ends the automatic reordering.
        final AnyScan explicit = AnyScan.create().setStartStopRowForPrefixScan("p").withStopRow("q");
        explicit.setReversed(true);
        assertArrayEquals(Bytes.toBytes("p"), explicit.getStartRow());
        assertArrayEquals(Bytes.toBytes("q"), explicit.getStopRow());
    }

    /** The qualifiers of the put's {@code cf} cells, in the order they were queued. */
    private static List<String> qualifiers(final AnyPut put) {
        return put.val()
                .getFamilyCellMap()
                .get(Bytes.toBytes("cf"))
                .stream()
                .map(cell -> Bytes.toString(cell.getQualifierArray(), cell.getQualifierOffset(), cell.getQualifierLength()))
                .toList();
    }
}
