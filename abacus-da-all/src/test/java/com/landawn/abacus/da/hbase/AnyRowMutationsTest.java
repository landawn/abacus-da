/*
 * Copyright (c) 2025, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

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

import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Mutation;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.da.TestBase;

/**
 * Pure unit tests for {@link AnyRowMutations} (no live HBase). Exercises
 * factory methods, mutation accumulation, and Row interface methods.
 */
public class AnyRowMutationsTest extends TestBase {

    // Construction and configuration

    // getRow / compareTo

    @Test
    public void testGetRow_matchesConstructorRowKey() {
        AnyRowMutations rm = AnyRowMutations.of("the-row-key");
        assertArrayEquals(Bytes.toBytes("the-row-key"), rm.getRow());
    }

    // Factories and insert operations

    @Test
    public void testAdd_incrementAndAppend_areAccepted() throws IOException {
        // RowMutations itself accepts any Mutation, and Table.mutateRow / checkAndMutate support
        // Increment and Append (RequestConverter.buildMultiRequest converts both). Only the
        // Table.batch(List<Row>) path is Put/Delete-only, so this wrapper must not reject them here.
        AnyRowMutations rm = AnyRowMutations.of("row");

        rm.add(new Append(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v")));
        rm.add(new Increment(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), 1L));

        assertEquals(2, rm.val().getMutations().size());
    }

    @Test
    public void testAdd_listWithIncrementAndAppend_isAccepted() throws IOException {
        AnyRowMutations rm = AnyRowMutations.of("row");
        Put put = new Put(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));

        rm.add(Arrays.<Mutation> asList(put, new Append(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"))));

        assertEquals(2, rm.val().getMutations().size());
    }

    // Updates and deletes

    @Test
    public void testAdd_deleteMutation() throws IOException {
        AnyRowMutations rm = AnyRowMutations.of("row");
        Delete delete = new Delete(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"));
        rm.add(delete);
        assertEquals(1, rm.val().getMutations().size());
    }

    // add(List<Mutation>)

    @Test
    public void testAdd_listOfMutations() throws IOException {
        AnyRowMutations rm = AnyRowMutations.of("row");
        Put put = new Put(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q1"), Bytes.toBytes("v1"));
        Delete delete = new Delete(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q2"));

        rm.add(Arrays.<Mutation> asList(put, delete));
        assertEquals(2, rm.val().getMutations().size());
    }

    @Test
    public void testAdd_listOfMutations_returnsSelf() throws IOException {
        AnyRowMutations rm = AnyRowMutations.of("row");
        Put put = new Put(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        AnyRowMutations returned = rm.add(Arrays.<Mutation> asList(put));
        assertSame(rm, returned);
    }

    @Test
    public void testAdd_nullMutation_throws() {
        AnyRowMutations rm = AnyRowMutations.of("row");

        assertThrows(IllegalArgumentException.class, () -> rm.add((Mutation) null));
    }

    // add(Mutation)

    @Test
    public void testAdd_putMutation_returnsSelf() throws IOException {
        AnyRowMutations rm = AnyRowMutations.of("row");
        Put put = new Put(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        AnyRowMutations returned = rm.add(put);
        assertSame(rm, returned);
        assertEquals(1, rm.val().getMutations().size());
    }

    @Test
    public void testEquals_identityBasedOnWrappedRowMutations() {
        AnyRowMutations a = AnyRowMutations.of("row");
        AnyRowMutations b = AnyRowMutations.of("row");
        AnyRowMutations alias = AnyRowMutations.of(a.val());
        assertFalse(a.equals(b));
        assertTrue(a.equals(alias));
        assertEquals(a.hashCode(), alias.hashCode());
    }

    @Test
    public void testEquals_nonAnyRowMutationsObject_returnsFalse() {
        AnyRowMutations rm = AnyRowMutations.of("row");
        assertFalse(rm.equals("not an AnyRowMutations"));
        assertFalse(rm.equals(null));
    }

    @Test
    public void testHashCode_identityBasedOnWrappedRowMutations() {
        AnyRowMutations rm = AnyRowMutations.of("row");
        assertEquals(System.identityHashCode(rm.val()), rm.hashCode());
    }

    // Independence: different instances are not aliased

    @Test
    public void testTwoInstances_differentUnderlyingRowMutations() {
        AnyRowMutations a = AnyRowMutations.of("row");
        AnyRowMutations b = AnyRowMutations.of("row");
        assertNotSame(a.val(), b.val());
    }

    // val()

    @Test
    public void testVal_returnsUnderlyingRowMutations() {
        AnyRowMutations rm = AnyRowMutations.of("row");
        RowMutations underlying = rm.val();
        assertNotNull(underlying);
        assertArrayEquals(Bytes.toBytes("row"), underlying.getRow());
    }

    // Queries and results

    @Test
    public void testAdd_listWithNullElement_isRejectedWithoutPartialAdd() {
        AnyRowMutations rm = AnyRowMutations.of("row");
        Put put = new Put(Bytes.toBytes("row")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));

        assertThrows(IllegalArgumentException.class, () -> rm.add(Arrays.<Mutation> asList(put, null)));
        assertEquals(0, rm.val().getMutations().size());
    }

    @Test
    public void testAdd_nullList_throws() {
        AnyRowMutations rm = AnyRowMutations.of("row");

        assertThrows(IllegalArgumentException.class, () -> rm.add((java.util.List<Mutation>) null));
    }

    // Additional contracts

    @Test
    public void testAdd_mismatchedRowKey_throws() {
        // Adding a mutation with a different row key should fail.
        AnyRowMutations rm = AnyRowMutations.of("row-a");
        Put put = new Put(Bytes.toBytes("row-b")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        assertThrows(IOException.class, () -> rm.add(put));
    }

    @Test
    public void testCompareTo_differentRows() {
        AnyRowMutations a = AnyRowMutations.of("a");
        AnyRowMutations b = AnyRowMutations.of("b");
        assertTrue(a.compareTo(b) < 0);
        assertTrue(b.compareTo(a) > 0);
    }

    @Test
    public void testCompareTo_sameRow_returnsZero() {
        AnyRowMutations a = AnyRowMutations.of("k");
        AnyRowMutations b = AnyRowMutations.of("k");
        assertEquals(0, a.compareTo(b));
    }

    // equals, hashCode, toString

    @Test
    public void testEquals_sameInstance() {
        AnyRowMutations rm = AnyRowMutations.of("row");
        assertEquals(rm, rm);
    }

    @Test
    public void testOf_byteArrayRowKey() {
        byte[] row = Bytes.toBytes("row-bytes");
        AnyRowMutations rm = AnyRowMutations.of(row);
        assertArrayEquals(row, rm.getRow());
    }

    @Test
    public void testOf_byteArrayWithCapacity() {
        byte[] row = Bytes.toBytes("row-bytes");
        AnyRowMutations rm = AnyRowMutations.of(row, 5);
        assertArrayEquals(row, rm.getRow());
    }

    // Factory methods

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
    public void testToString_informativeWithRowAndMutations() throws IOException {
        AnyRowMutations rm = AnyRowMutations.of("row-abc").add(AnyPut.of("row-abc").addColumn("cf", "q", "v"));
        String s = rm.toString();
        assertNotNull(s);
        assertTrue(s.contains("AnyRowMutations{"));
        assertTrue(s.contains("row=row-abc"));
        assertTrue(s.contains("mutations="));
    }

    @Test
    public void testVal_consistentAcrossCalls() {
        AnyRowMutations rm = AnyRowMutations.of("row");
        assertSame(rm.val(), rm.val());
    }

    // ---- 2026-10-19 sliceP ----

    /** Pins the add(List) doc: a mismatched row key anywhere in the list rejects the whole list (no partial add). */
    @Test
    public void testAddList_mismatchedRowKey_addsNothing_sliceP() {
        AnyRowMutations rm = AnyRowMutations.of("row-a");
        Put ok = new Put(Bytes.toBytes("row-a")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        Put bad = new Put(Bytes.toBytes("row-b")).addColumn(Bytes.toBytes("cf"), Bytes.toBytes("q"), Bytes.toBytes("v"));
        assertThrows(IOException.class, () -> rm.add(Arrays.asList(ok, bad)));
        assertEquals(0, rm.val().getMutations().size());
    }

    // ---- 2026-10-24 sliceO ----

    /** Pins the of(byte[]) / of(byte[], int) docs: RowMutations copies the row key, so later changes to the caller's array do not leak in. */
    @Test
    public void testOf_byteArrayRowKey_rowIsACopyOfTheArray_sliceO() {
        final byte[] row = Bytes.toBytes("row-bytes");
        final AnyRowMutations plain = AnyRowMutations.of(row);
        final AnyRowMutations sized = AnyRowMutations.of(row, 5);
        final AnyRowMutations viaObject = AnyRowMutations.of((Object) row);

        row[0] = 'X';

        org.junit.jupiter.api.Assertions.assertAll(() -> assertNotSame(row, plain.getRow()), () -> assertNotSame(row, sized.getRow()),
                () -> assertNotSame(row, viaObject.getRow()), () -> assertArrayEquals(Bytes.toBytes("row-bytes"), plain.getRow()),
                () -> assertArrayEquals(Bytes.toBytes("row-bytes"), sized.getRow()), () -> assertArrayEquals(Bytes.toBytes("row-bytes"), viaObject.getRow()));
    }

    // ---- 2026-10-27 sliceO ----

    /** Pins the of(Object) / of(Object, int) docs: an empty value wrapper converts to no bytes and is rejected like a null row key. */
    @Test
    public void testOf_emptyValueWrapperRowKey_throwsIllegalArgumentException_sliceO() {
        final Object emptyOptional = java.util.Optional.empty();

        org.junit.jupiter.api.Assertions.assertAll(() -> assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(emptyOptional)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(emptyOptional, 4)),
                () -> assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(com.landawn.abacus.util.Holder.of(null))),
                () -> assertArrayEquals(Bytes.toBytes("k"), AnyRowMutations.of(java.util.Optional.of("k")).getRow()));
    }

    @Test
    public void testMaxPriorityForEmptyAndDefaultPriorityBatches() throws IOException {
        final AnyRowMutations batch = AnyRowMutations.of("row1");
        assertEquals(Integer.MIN_VALUE, batch.getMaxPriority());

        batch.add(AnyPut.of("row1").addColumn("cf", "q", "v"));
        assertEquals(org.apache.hadoop.hbase.HConstants.PRIORITY_UNSET, batch.getMaxPriority());
    }

    @Test
    public void testOfRowMutations_addAnyMutations_getMutationsAndMaxPriority() throws IOException {
        final RowMutations nativeRm = new RowMutations(Bytes.toBytes("row1"));
        final AnyRowMutations wrapped = AnyRowMutations.of(nativeRm);
        assertSame(nativeRm, wrapped.val());
        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of((RowMutations) null));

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

        // Null guards & row mismatch
        assertThrows(IllegalArgumentException.class, () -> wrapped.add((AnyPut) null));
        assertThrows(IllegalArgumentException.class, () -> wrapped.add((AnyDelete) null));
        assertThrows(IllegalArgumentException.class, () -> wrapped.add((AnyAppend) null));
        assertThrows(IllegalArgumentException.class, () -> wrapped.add((AnyIncrement) null));
        assertThrows(IOException.class, () -> wrapped.add(AnyPut.of("other").addColumn("cf", "q", "v")));
    }

    @Test
    public void testOfMutationList_batchesTheMutationsForTheirRow() throws IOException {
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
    public void testOfNonMutationList_isStillARowKeyValue() {
        final List<String> key = List.of("a", "b");
        assertArrayEquals(Bytes.toBytes(com.landawn.abacus.util.N.stringOf(key)), AnyRowMutations.of(key).getRow());

        final List<?> unknown = key;
        assertArrayEquals(AnyRowMutations.of(key).getRow(), AnyRowMutations.of(unknown).getRow());
        final List<?> batch = List.of(new Put(Bytes.toBytes("row1")));
        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(batch));

        // The elements are wrappers, not mutations: a batch passed by mistake must not become a text row key.
        assertThrows(IllegalArgumentException.class, () -> AnyRowMutations.of(List.of(AnyPut.of("row1"))));

        // A raw list binds to of(List<? extends Mutation>) unless it is cast.
        @SuppressWarnings("rawtypes")
        final List raw = key;
        assertArrayEquals(AnyRowMutations.of(key).getRow(), AnyRowMutations.of((Object) raw).getRow());
    }
}
