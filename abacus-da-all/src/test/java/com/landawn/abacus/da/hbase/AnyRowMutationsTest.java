/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import org.apache.hadoop.hbase.HConstants;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.N;

/**
 * Unit tests for {@link AnyRowMutations} (no live HBase), ordered to mirror
 * {@code AnyRowMutations.java}.
 */
public class AnyRowMutationsTest extends TestBase {

    // Factory methods: of(...)

    @Test
    public void testOf_stringRowKey() {
        AnyRowMutations rm = AnyRowMutations.of("row-1");
        assertNotNull(rm);
        assertArrayEquals(Bytes.toBytes("row-1"), rm.getRow());
    }

    @Test
    public void testOf_stringRowKeyWithCapacity() {
        AnyRowMutations rm = AnyRowMutations.of("row-1", 10);
        assertNotNull(rm);
        assertArrayEquals(Bytes.toBytes("row-1"), rm.getRow());
    }

    @Test
    public void testOf_byteArrayRowKey_andWithCapacity_copiesArray() {
        final byte[] row = Bytes.toBytes("row-bytes");
        final AnyRowMutations plain = AnyRowMutations.of(row);
        final AnyRowMutations sized = AnyRowMutations.of(row, 5);
        final AnyRowMutations viaObject = AnyRowMutations.of((Object) row);

        row[0] = 'X';

        assertAll(() -> assertNotSame(row, plain.getRow()), () -> assertNotSame(row, sized.getRow()), () -> assertNotSame(row, viaObject.getRow()),
                () -> assertArrayEquals(Bytes.toBytes("row-bytes"), plain.getRow()), () -> assertArrayEquals(Bytes.toBytes("row-bytes"), sized.getRow()),
                () -> assertArrayEquals(Bytes.toBytes("row-bytes"), viaObject.getRow()));
    }

    @Test
    public void testOf_emptyValueWrapperRowKey_throwsIllegalArgumentException() {
        final Object emptyOptional = Optional.empty();

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(emptyOptional)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(emptyOptional, 4)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(Holder.of(null))),
                () -> assertArrayEquals(Bytes.toBytes("k"), AnyRowMutations.of(Optional.of("k")).getRow()));
    }

    @Test
    public void testOf_operationAsRowKey_throwsIae() {
        final Object anyPut = AnyPut.of("r");
        final Object put = new Put(Bytes.toBytes("r"));

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(anyPut)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(put, 2)));
    }

    @Test
    public void testOf_mutationList_batchesMutationsForTheirRow() throws IOException {
        final Put put = new Put(Bytes.toBytes("row1")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        final Delete delete = new Delete(Bytes.toBytes("row1")).addColumns(Bytes.toBytes("cf"), Bytes.toBytes("q2"));
        final List<Mutation> source = new ArrayList<>(List.of(put, delete));

        final AnyRowMutations batch = AnyRowMutations.of(source);
        source.clear();

        assertArrayEquals(Bytes.toBytes("row1"), batch.getRow());
        assertEquals(2, batch.getMutations().size());
        assertSame(put, batch.getMutations().get(0));
        assertSame(delete, batch.getMutations().get(1));

        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of((List<Put>) null));
        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(new ArrayList<>()));
        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(Arrays.asList((Put) null, put)));
        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(Arrays.asList(put, null)));
        assertThrows(IOException.class, () -> AnyRowMutations.of(List.of(put, new Put(Bytes.toBytes("row2")))));
    }

    @Test
    public void testOf_nonMutationList_isRowKeyValue() {
        final List<String> key = List.of("a", "b");
        assertArrayEquals(Bytes.toBytes(N.stringOf(key)), AnyRowMutations.of(key).getRow());

        final List<?> unknown = key;
        assertArrayEquals(AnyRowMutations.of(key).getRow(), AnyRowMutations.of(unknown).getRow());
        final List<?> batch = List.of(new Put(Bytes.toBytes("row1")));
        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(batch));

        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(List.of(AnyPut.of("row1"))));

        @SuppressWarnings("rawtypes")
        final List raw = key;
        assertArrayEquals(AnyRowMutations.of(key).getRow(), AnyRowMutations.of((Object) raw).getRow());
    }

    @Test
    public void testOf_rowMutations_wrapsByReferenceAndRejectsNull() {
        final RowMutations nativeRm = new RowMutations(Bytes.toBytes("row1"));
        final AnyRowMutations wrapped = AnyRowMutations.of(nativeRm);
        assertSame(nativeRm, wrapped.val());
        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of((RowMutations) null));
    }

    // val()

    @Test
    public void testVal_returnsConsistentAndDistinctUnderlyingRowMutations() {
        AnyRowMutations a = AnyRowMutations.of("row");
        AnyRowMutations b = AnyRowMutations.of("row");
        RowMutations underlying = a.val();
        assertNotNull(underlying);
        assertArrayEquals(Bytes.toBytes("row"), underlying.getRow());
        assertSame(underlying, a.val());
        assertNotSame(a.val(), b.val());
    }

    // add(Mutation)

    @Test
    public void testAdd_putAndDeleteMutations() throws IOException {
        AnyRowMutations rm = AnyRowMutations.of("row");
        Put put = new Put(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        Delete delete = new Delete(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"));

        assertSame(rm, rm.add(put));
        assertSame(rm, rm.add(delete));
        assertEquals(2, rm.val().getMutations().size());
    }

    @Test
    public void testAdd_incrementAndAppend_areAccepted() throws IOException {
        AnyRowMutations rm = AnyRowMutations.of("row");

        rm.add(new Append(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v")));
        rm.add(new Increment(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L));

        assertEquals(2, rm.val().getMutations().size());
    }

    @Test
    public void testAdd_nullOrMismatchedRowMutation_throws() {
        AnyRowMutations rm = AnyRowMutations.of("row-a");
        assertThrows(IllegalArgumentException.class, () -> rm.add((Mutation) null));

        Put put = new Put(Bytes.toBytes("row-b")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        assertThrows(IOException.class, () -> rm.add(put));
    }

    // add(AnyPut / AnyDelete / AnyAppend / AnyIncrement)

    @Test
    public void testAdd_anyMutationWrappers_chainAndValidate() throws IOException {
        final AnyRowMutations wrapped = AnyRowMutations.of("row1");
        final AnyPut put = AnyPut.of("row1").addColumn("cf", "q", "v").setPriority(5);
        final AnyDelete del = AnyDelete.of("row1").addColumn("cf", "q2").setPriority(12);
        final AnyAppend append = AnyAppend.of("row1").addColumn("cf", "q3", "tail").setPriority(7);
        final AnyIncrement inc = AnyIncrement.of("row1").addColumn("cf", "q4", 1L).setPriority(3);

        assertSame(wrapped, wrapped.add(put).add(del).add(append).add(inc));
        assertEquals(4, wrapped.getMutations().size());
        assertEquals(12, wrapped.getMaxPriority());
        assertSame(put.val(), wrapped.getMutations().get(0));
        assertSame(del.val(), wrapped.getMutations().get(1));
        assertSame(append.val(), wrapped.getMutations().get(2));
        assertSame(inc.val(), wrapped.getMutations().get(3));

        assertThrows(IllegalArgumentException.class, () -> wrapped.add((AnyPut) null));
        assertThrows(IllegalArgumentException.class, () -> wrapped.add((AnyDelete) null));
        assertThrows(IllegalArgumentException.class, () -> wrapped.add((AnyAppend) null));
        assertThrows(IllegalArgumentException.class, () -> wrapped.add((AnyIncrement) null));
        assertThrows(IOException.class, () -> wrapped.add(AnyPut.of("other").addColumn("cf", "q", "v")));
    }

    // add(List<? extends Mutation>)

    @Test
    public void testAdd_listOfMutations_returnsSelfAndAcceptsAllTypes() throws IOException {
        AnyRowMutations rm = AnyRowMutations.of("row");
        Put put = new Put(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q1"), Bytes.toBytes("v1"));
        Delete delete = new Delete(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q2"));
        Append append = new Append(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q3"), Bytes.toBytes("v3"));

        AnyRowMutations returned = rm.add(Arrays.<Mutation> asList(put, delete, append));
        assertSame(rm, returned);
        assertEquals(3, rm.val().getMutations().size());
    }

    @Test
    public void testAdd_nullListOrListWithNullElement_rejectedWithoutPartialAdd() {
        AnyRowMutations rm = AnyRowMutations.of("row");
        assertThrows(IllegalArgumentException.class, () -> rm.add((List<Mutation>) null));

        Put put = new Put(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        assertThrows(IllegalArgumentException.class, () -> rm.add(Arrays.<Mutation> asList(put, null)));
        assertEquals(0, rm.val().getMutations().size());
    }

    @Test
    public void testAdd_listWithMismatchedRowKey_addsNothing() {
        AnyRowMutations rm = AnyRowMutations.of("row-a");
        Put ok = new Put(Bytes.toBytes("row-a")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        Put bad = new Put(Bytes.toBytes("row-b")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        assertThrows(IOException.class, () -> rm.add(Arrays.asList(ok, bad)));
        assertEquals(0, rm.val().getMutations().size());
    }

    // getRow / getMutations / getMaxPriority

    @Test
    public void testGetRow_matchesConstructorRowKey() {
        AnyRowMutations rm = AnyRowMutations.of("the-row-key");
        assertArrayEquals(Bytes.toBytes("the-row-key"), rm.getRow());
    }

    @Test
    public void testGetMaxPriority_forEmptyAndDefaultPriorityBatches() throws IOException {
        final AnyRowMutations batch = AnyRowMutations.of("row1");
        assertEquals(Integer.MIN_VALUE, batch.getMaxPriority());

        batch.add(AnyPut.of("row1").addColumn("cf", "q", "v"));
        assertEquals(HConstants.PRIORITY_UNSET, batch.getMaxPriority());
    }

    // compareTo

    @SuppressWarnings("deprecation")
    @Test
    public void testCompareTo_sameAndDifferentRows() {
        AnyRowMutations a = AnyRowMutations.of("a");
        AnyRowMutations b = AnyRowMutations.of("b");
        assertTrue(a.compareTo(b) < 0);
        assertTrue(b.compareTo(a) > 0);
        assertEquals(0, a.compareTo(AnyRowMutations.of("a")));
    }

    // hashCode / equals / toString

    @Test
    public void testHashCode_andEquals_identityBasedOnWrappedRowMutations() {
        AnyRowMutations a = AnyRowMutations.of("row");
        AnyRowMutations b = AnyRowMutations.of("row");
        AnyRowMutations alias = AnyRowMutations.of(a.val());

        assertEquals(System.identityHashCode(a.val()), a.hashCode());
        assertEquals(a, a);
        assertFalse(a.equals(b));
        assertTrue(a.equals(alias));
        assertEquals(a.hashCode(), alias.hashCode());
        assertFalse(a.equals("not an AnyRowMutations"));
        assertFalse(a.equals(null));
    }

    @Test
    public void testToString_informativeWithRowAndMutations() throws IOException {
        AnyRowMutations rm = AnyRowMutations.of("row-abc").add(AnyPut.of("row-abc").addColumn("cf", "q", "v"));
        String s = rm.toString();
        assertNotNull(s);
        assertTrue(s.contains("AnyRowMutations{"));
        assertTrue(s.contains("row=row-abc"));
        assertTrue(s.contains("mutations="));
    }
}
