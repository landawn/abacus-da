/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellComparator;
import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.NamingPolicy;

/** The entity reader must recover every unambiguous cell written by the entity writer. */
class HBaseColumnAliasTest {
    @ColumnFamily("cf")
    public static class PartitionedRow extends Keyed {
        @ColumnFamily("previous")
        public String display_name;
        public Display current;
        public String displayName;
    }

    public static class Display {
        @Column(name = "display_name")
        public String text;
    }

    @Test
    void aNestedQualifierInTheDefaultFamilyBeatsANamingVariantFromAnotherFamily() {
        final Result data = sorted(
                List.of(cell("previous", "display_name", 1, "old"), cell("cf", "display_name", 2, "nested"), cell("cf", "displayName", 1, "current")));
        final PartitionedRow row = HBaseExecutor.toEntity(data, PartitionedRow.class);
        assertEquals("old", row.display_name);
        assertEquals("current", row.displayName);
        assertEquals("nested", row.current.text);
    }

    @ColumnFamily("cf")
    public static class History extends Keyed {
        public Set<HBaseColumn<String>> changes;
    }

    @Test
    void versionSetsAcceptAnExactDuplicateButPreserveAnotherTimestamp() {
        final Result data = sorted(List.of(cell("cf", "changes", 2, "A"), cell("cf", "changes", 2, "A"), cell("cf", "changes", 1, "A")));
        assertEquals(Set.of(HBaseColumn.valueOf("A", 2L), HBaseColumn.valueOf("A", 1L)), HBaseExecutor.toEntity(data, History.class).changes);
    }

    @Test
    void partialPutsDistinguishExactColumnNamesThatDifferOnlyInCase() {
        final CaseColumns row = new CaseColumns();
        final AnyPut lower = AnyPut.create(row, List.of("upc"));
        assertTrue(lower.has("cf", "upc", "lower"));
        assertEquals(1, lower.size());
        final AnyPut both = AnyPut.create(List.of(row), List.of("UPC", "upc", "upper")).getFirst();
        assertTrue(both.has("cf", "UPC", "upper"));
        assertTrue(both.has("cf", "upc", "lower"));
        assertEquals(2, both.size());
    }

    @ColumnFamily("cf")
    public static class CaseColumns extends Keyed {
        @Column(name = "UPC")
        public String upper = "upper";
        @Column(name = "upc")
        public String lower = "lower";
    }

    @Test
    void aConcreteGenericArrayArgumentRetainsItsElementType() {
        final Result row = sorted(List.of(cell("data", "value", 1, "[[1,2]]")));
        final ArrayParent read = HBaseExecutor.toEntity(row, ArrayParent.class);
        assertEquals(List.of(1L, 2L), read.data.value[0]);
    }

    @Test
    void genericArrayArgumentsSurviveAWriteAndRead() {
        final ArrayParent row = new ArrayParent();
        row.data = new Box<>();
        row.data.value = new List[] { List.of(1L, 2L), List.of(), List.of(3L) };
        final ArrayParent read = roundTrip(row, ArrayParent.class, NamingPolicy.CAMEL_CASE);
        // The stored JSON must become an array again, with Long and not Integer elements.
        assertArrayEquals(row.data.value, read.data.value);

        final MapArrayParent maps = new MapArrayParent();
        maps.data = new Box<>();
        maps.data.value = new Map[][] { { Map.of("a", 1L) }, { Map.of("b", 2L), Map.of() } };
        assertArrayEquals(maps.data.value, roundTrip(maps, MapArrayParent.class, NamingPolicy.SNAKE_CASE).data.value);
    }

    public static class MapArrayParent extends Keyed {
        public Box<Map<String, Long>[][]> data;
    }

    public static class Box<T> {
        public T value;
    }

    public static class ArrayParent extends Keyed {
        public Box<List<Long>[]> data;
    }

    @Test
    void nestedColumnsCanBeNamedAfterTheRowKeyAndAnotherFlattenedProperty() {
        final Order row = new Order();
        row.shipping = new Address();
        row.shipping.id = "address-id";
        row.shipping.contact = "contact-id";
        row.contact = new Contact();
        row.contact.email = "test@example.org";

        for (final NamingPolicy policy : NamingPolicy.values()) {
            final Order read = roundTrip(row, Order.class, policy);
            assertEquals("row", read.getId(), policy.name());
            assertNotNull(read.shipping, policy.name());
            assertEquals("address-id", read.shipping.id, policy.name());
            assertEquals("contact-id", read.shipping.contact, policy.name());
            assertEquals(row.contact.email, read.contact.email, policy.name());
        }
    }

    @Test
    void aScalarStoredAtTheEmptyQualifierCannotTakeANestedBeansColumn() {
        final Parent row = new Parent();
        row.name = "outer";
        row.profile = new Profile();
        row.profile.name = "inner";

        final Parent read = roundTrip(row, Parent.class, NamingPolicy.CAMEL_CASE);
        assertEquals("outer", read.name);
        assertEquals("inner", read.profile.name);
    }

    @Test
    void aFlattenedBeanCannotHideAnExplicitScalarColumnWithTheSameName() {
        final WithBadge row = new WithBadge();
        row.badge = "badge";
        row.profile = new Profile();
        row.profile.name = "child";
        final WithBadge read = roundTrip(row, WithBadge.class, NamingPolicy.CAMEL_CASE);
        assertEquals("badge", read.badge);
        assertEquals("child", read.profile.name);
    }

    @Test
    void emptyQualifierAndTwoNestedBeansCanShareAFamily() {
        final Shared row = new Shared();
        row.profile = new Profile();
        row.profile.name = "child";
        row.contact = new Contact();
        row.contact.email = "user@example.org";
        row.userName = "outer";

        final Shared read = roundTrip(row, Shared.class, NamingPolicy.SNAKE_CASE);
        assertEquals("outer", read.userName);
        assertEquals("child", read.profile.name);
        assertEquals(row.contact.email, read.contact.email);
    }

    @Test
    void aFamilyWithoutAScalarIgnoresOrphanedEmptyQualifiers() {
        // An earlier schema may have stored a scalar at cf: before the family held flattened beans.
        final Cell old = cell("cf", "", 3, "legacy scalar");
        final Order orphan = HBaseExecutor.toEntity(sorted(List.of(old)), Order.class);
        assertEquals("row", orphan.getId());
        assertNull(orphan.shipping);
        assertNull(orphan.contact);

        final Order mixed = HBaseExecutor.toEntity(sorted(List.of(old, cell("cf", "email", 2, "new@example.org"))), Order.class);
        assertNull(mixed.shipping);
        assertEquals("new@example.org", mixed.contact.email);
    }

    @Test
    void rowsWrittenWithSeveralNamingPoliciesKeepTheLatestScalarAndMergeVersions() {
        final Result row = sorted(List.of(cell("cf", "userName", 5, "current"), cell("cf", "user_name", 4, "previous"),
                cell("cf", "currentStatus", 3, "previous"), cell("cf", "current_status", 6, "current"), cell("cf", "savedValues", 4, "40"),
                cell("cf", "savedValues", 2, "20"), cell("cf", "saved_values", 5, "50"), cell("cf", "saved_values", 3, "30"), cell("cf", "valueMap", 5, "55"),
                cell("cf", "value_map", 4, "44")));

        final Migration read = HBaseExecutor.toEntity(row, Migration.class);
        assertEquals("current", read.userName);
        assertEquals(HBaseColumn.valueOf("current", 6L), read.currentStatus);
        assertEquals(List.of(HBaseColumn.valueOf(50, 5), HBaseColumn.valueOf(40, 4), HBaseColumn.valueOf(30, 3), HBaseColumn.valueOf(20, 2)), read.savedValues);
        assertEquals(Map.of(5L, HBaseColumn.valueOf(55, 5L), 4L, HBaseColumn.valueOf(44, 4L)), read.valueMap);
    }

    @Test
    void onlyTheWinningCellNeedsToBeDecodableAndTiesRetainTheLaterAlias() {
        final Result row = sorted(
                List.of(cell("cf", "userName", 5, "first"), cell("cf", "user_name", 5, "second"), cell("cf", "totalCount", 2, "not-an-integer"),
                        cell("cf", "total_count", 3, "99"), cell("cf", "itemCount", 5, "7"), cell("cf", "item_count", 4, "not-an-integer")));

        final Migration read = HBaseExecutor.toEntity(row, Migration.class);
        assertEquals("second", read.userName);
        assertEquals(99, read.totalCount);
        assertEquals(HBaseColumn.valueOf(7, 5), read.itemCount);
    }

    @Test
    void aliasesOfTwoNestedBeansOfTheSameClassStayIndependent() {
        final Result row = sorted(List.of(cell("home", "userName", 7, "home"), cell("home", "user_name", 4, "old"), cell("work", "userName", 3, "old"),
                cell("work", "user_name", 9, "work"), cell("home", "savedValues", 3, "3"), cell("home", "saved_values", 2, "2"),
                cell("work", "saved_values", 1, "1")));

        final Contacts read = HBaseExecutor.toEntity(row, Contacts.class);
        assertEquals("home", read.home.userName);
        assertEquals("work", read.work.userName);
        assertEquals(List.of(HBaseColumn.valueOf(3, 3), HBaseColumn.valueOf(2, 2)), read.home.savedValues);
        assertEquals(List.of(HBaseColumn.valueOf(1, 1)), read.work.savedValues);
    }

    @Test
    void nestedFamiliesAcceptMixedNamingPoliciesAndIgnoreUnmappedCells() {
        final Result row = sorted(List.of(cell("home", "", 1, "unrelated"), cell("home", "USER_NAME", 4, "current"), cell("home", "userName", 2, "previous"),
                cell("home", "unused", 3, "v"), cell("work", "unused", 5, "v")));
        final Contacts restored = HBaseExecutor.toEntity(row, Contacts.class);
        assertEquals("current", restored.home.userName);
        assertNull(restored.work);
    }

    @Test
    void computedRecordGettersAreNeitherDecodedNorInvokedForExistingDefaults() {
        final Result row = sorted(List.of(cell("cf", "label", 2, "23"), cell("cf", "total", 1, "stale")));
        assertEquals(new Stat("23", 0), HBaseExecutor.toEntity(row, Stat.class));

        final Stats restored = HBaseExecutor.toEntity(row, Stats.class);
        assertEquals(new Stat("23", 7), restored.stat);
        assertEquals(23, restored.stat.getTotal());
    }

    @Test
    void theLaterAliasWinsAtAnIdenticalTimestampSoWritingBackIsUnambiguous() {
        final Result row = sorted(List.of(cell("cf", "savedValues", 5, "40"), cell("cf", "saved_values", 5, "50"), cell("cf", "saved_values", 4, "44"),
                cell("cf", "valueMap", 5, "40"), cell("cf", "value_map", 5, "50")));
        final Migration read = HBaseExecutor.toEntity(row, Migration.class);
        assertEquals(List.of(HBaseColumn.valueOf(50, 5), HBaseColumn.valueOf(44, 4)), read.savedValues);
        assertEquals(Map.of(5L, HBaseColumn.valueOf(50, 5L)), read.valueMap);
        assertEquals(2, AnyPut.create(read).get("cf", "savedValues").size());
    }

    @Test
    void generatedPutsRejectTwoPropertiesClaimingTheSameCellButAllowSparseWrites() {
        final DuplicateNames row = new DuplicateNames();
        row.code = "explicit";
        row.upc = "conventional";
        row.other = "other-family";

        final IllegalArgumentException conflict = assertThrows(IllegalArgumentException.class, () -> AnyPut.create(row, NamingPolicy.SCREAMING_SNAKE_CASE));
        assertTrue(conflict.getMessage().contains("cf:UPC"));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.toPut(List.of(row), NamingPolicy.SCREAMING_SNAKE_CASE));
        assertEquals(3, AnyPut.create(row, NamingPolicy.CAMEL_CASE).size());
        assertEquals(2, AnyPut.create(row, List.of("code", "other"), NamingPolicy.SCREAMING_SNAKE_CASE).size());

        row.upc = null;
        assertEquals(2, AnyPut.create(row, NamingPolicy.SCREAMING_SNAKE_CASE).size());
        row.nested = new Code();
        row.nested.upc = "flattened";
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(row, NamingPolicy.SCREAMING_SNAKE_CASE));
    }

    @Test
    void aConflictInTheLastMappedRowPreventsTheWholeBatchFromBeingSubmitted() throws IOException {
        final DuplicateNames valid = new DuplicateNames();
        valid.code = "one";
        final DuplicateNames invalid = new DuplicateNames();
        invalid.setId("second");
        invalid.code = "two";
        invalid.upc = "duplicate";

        final Connection connection = mock(Connection.class);
        when(connection.getAdmin()).thenReturn(mock(Admin.class));
        try (HBaseExecutor executor = new HBaseExecutor(connection)) {
            final var mapper = executor.mapper(DuplicateNames.class, "rows", NamingPolicy.SCREAMING_SNAKE_CASE);
            assertThrows(IllegalArgumentException.class, () -> mapper.put(invalid));
            assertThrows(IllegalArgumentException.class, () -> mapper.put(List.of(valid, invalid)));
        }
        verify(connection, never()).getTable(TableName.valueOf("rows"));
    }

    @Test
    void unorderedVersionsKeepTheirOrderAndCompareTheFullTimestamp() {
        final DuplicateNames row = new DuplicateNames();
        row.code = "value";
        row.history = new ArrayList<>();
        // Include both an unordered run of nearby timestamps and an unrelated version
        // whose low six bits match the first timestamp.
        final List<Long> times = List.of(128L, 132L, 131L, 129L, 130L, 137L, 136L, 135L, 134L, 133L, Long.MAX_VALUE, 192L);
        for (final long timestamp : times) {
            row.history.add(HBaseColumn.valueOf(row.history.size(), timestamp));
        }
        final var put = AnyPut.toPut(List.of(row)).getFirst();
        assertEquals(times, put.get(Bytes.toBytes("cf"), Bytes.toBytes("history")).stream().map(Cell::getTimestamp).toList());
        row.history.add(HBaseColumn.valueOf(999, 136L));
        final var duplicate = assertThrows(IllegalArgumentException.class, () -> AnyPut.toPut(List.of(row)));
        assertTrue(duplicate.getMessage().contains("cf:history"));
        assertTrue(duplicate.getMessage().contains("timestamp 136"));
    }

    @Test
    void separatedQualifiersCannotHideADuplicateInALongHistory() {
        final DuplicateNames row = new DuplicateNames();
        row.code = "explicit";
        row.upc = "conventional";
        row.history = new ArrayList<>();
        for (int i = 100; i > 0; i--) {
            row.history.add(HBaseColumn.valueOf(i, i));
        }
        final List<String> properties = List.of("code", "history", "upc");
        assertEquals(102, AnyPut.create(row, properties, NamingPolicy.CAMEL_CASE).size());
        final var duplicate = assertThrows(IllegalArgumentException.class, () -> AnyPut.create(row, properties, NamingPolicy.SCREAMING_SNAKE_CASE));
        assertTrue(duplicate.getMessage().contains("cf:UPC"));
        assertTrue(duplicate.getMessage().contains("server timestamp"));
    }

    @Test
    void generatedVersionsNeedDistinctTimestampsIncludingTheServerTimePlaceholder() {
        final DuplicateNames row = new DuplicateNames();
        row.history = List.of(HBaseColumn.valueOf(1), HBaseColumn.valueOf(2));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(row));

        row.history = new ArrayList<>();
        for (int i = 1; i <= 20; i++) {
            row.history.add(HBaseColumn.valueOf(i, i));
        }
        assertEquals(20, AnyPut.create(row).size());
        row.history.add(HBaseColumn.valueOf(100, 1));
        assertThrows(IllegalArgumentException.class, () -> AnyPut.create(row));
    }

    @ColumnFamily("cf")
    public static class DuplicateNames extends Keyed {
        @Column(name = "UPC")
        public String code;
        public String upc;
        @ColumnFamily("other")
        @Column(name = "UPC")
        public String other;
        public Code nested;
        public List<HBaseColumn<Integer>> history;
    }

    public static class Code {
        public String upc;
    }

    @Test
    void swappedAndCaseSensitiveExplicitQualifiersKeepTheirOwnersAtBothLevels() {
        for (final NamingPolicy policy : NamingPolicy.values()) {
            final ExplicitNames row = new ExplicitNames();
            row.first = "first";
            row.second = "second";
            row.upper = "UPPER";
            row.lower = "lower";
            row.nested = new ExplicitChild();
            row.nested.left = "left";
            row.nested.right = "right";
            row.nested.upc = "child-lower";
            row.nested.UPC = "CHILD-UPPER";

            final ExplicitNames read = roundTrip(row, ExplicitNames.class, policy);
            assertEquals(row.first, read.first, policy.name());
            assertEquals(row.second, read.second, policy.name());
            assertEquals(row.upper, read.upper, policy.name());
            assertEquals(row.lower, read.lower, policy.name());
            assertEquals(row.nested.left, read.nested.left, policy.name());
            assertEquals(row.nested.right, read.nested.right, policy.name());
            assertEquals(row.nested.upc, read.nested.upc, policy.name());
            assertEquals(row.nested.UPC, read.nested.UPC, policy.name());
        }
    }

    @ColumnFamily("cf")
    public static class ExplicitNames extends Keyed {
        @Column(name = "second")
        public String first;
        @Column(name = "first")
        public String second;
        @Column(name = "UPC")
        public String upper;
        @Column(name = "upc")
        public String lower;
        @ColumnFamily("child")
        public ExplicitChild nested;
    }

    public static class ExplicitChild {
        @Column(name = "right")
        public String left;
        @Column(name = "left")
        public String right;
        @Column(name = "UPC")
        public String upc;
        @Column(name = "upc")
        public String UPC;
    }

    @Test
    void nestedAliasesStayWithTheirWriterWhenAnotherPropertyAlreadyClaimsTheFamily() {
        final NestedAliases source = new NestedAliases();
        source.marker = new Profile();
        source.marker.name = "outer";
        source.userName = new AlternateNames();
        source.userName.first_name = "inner";

        final NestedAliases read = roundTrip(source, NestedAliases.class, NamingPolicy.SNAKE_CASE);
        assertEquals("outer", read.marker.name);
        assertNotNull(read.userName);
        assertEquals("inner", read.userName.first_name);
        assertNull(read.userName.firstName);
    }

    @Test
    void contestedFamilyVariantsCannotLoseEveryNestedWriter() {
        final SharedVariants row = new SharedVariants();
        row.USER_NAME = "scalar";
        row.userName = new Contact();
        row.userName.email = "test@example.org";

        final SharedVariants read = roundTrip(row, SharedVariants.class, NamingPolicy.SCREAMING_SNAKE_CASE);
        assertEquals("scalar", read.USER_NAME);
        assertNotNull(read.userName);
        assertEquals(row.userName.email, read.userName.email);
        assertNull(read.user_name);
    }

    @Test
    void theRowKeyAndAnUnrelatedBeanNameCannotClaimAContestedNestedColumn() {
        final MultipleAddresses row = new MultipleAddresses();
        row.first = new Address();
        row.first.id = "child-id";
        row.first.contact = "child-contact";
        row.contact = new Contact();
        row.contact.email = "test@example.org";

        final MultipleAddresses read = roundTrip(row, MultipleAddresses.class, NamingPolicy.CAMEL_CASE);
        assertEquals("row", read.getId());
        assertNotNull(read.first);
        assertEquals("child-id", read.first.id);
        assertEquals("child-contact", read.first.contact);
        assertNull(read.second);
        assertEquals(row.contact.email, read.contact.email);
    }

    @Test
    void aGetterOnlyNestedPropertyWithNoBackingFieldCannotAcceptCells() {
        final Result row = sorted(List.of(cell("cf", "email", 1, "ignored"), cell("cf", "name", 2, "sibling")));
        assertEquals("sibling", HBaseExecutor.toEntity(row, Computed.class).name);
        // Records expose computed getters to the property mapper, but the constructor has no slot for them.
        assertEquals(new ComputedView("sibling"), HBaseExecutor.toEntity(row, ComputedView.class));
    }

    public static class AlternateNames {
        public String first_name;
        public String firstName;
    }

    public static class NestedAliases extends Keyed {
        @ColumnFamily("user_name")
        public Profile marker;
        public AlternateNames userName;
    }

    public static class SharedVariants extends Keyed {
        public String USER_NAME;
        public Contact userName;
        public Contact user_name;
    }

    @ColumnFamily("cf")
    public static class MultipleAddresses extends Keyed {
        public Address first;
        public Address second;
        public Contact contact;
    }

    @ColumnFamily("cf")
    public static class Computed {
        public String name;

        public Contact getContact() {
            throw new AssertionError("A computed nested getter must not be invoked during a read");
        }
    }

    @ColumnFamily("cf")
    public record ComputedView(String name) {
        public Contact getContact() {
            throw new AssertionError("A computed record property cannot be used as a write target");
        }
    }

    @ColumnFamily("cf")
    public record Stat(String label, int count) {
        public int getTotal() {
            return Integer.parseInt(label);
        }
    }

    @ColumnFamily("cf")
    public static class Stats {
        public Stat stat = new Stat("unreadable", 7);
    }

    private static <T> T roundTrip(final T row, final Class<T> type, final NamingPolicy policy) {
        final List<Cell> cells = new ArrayList<>();
        AnyPut.create(row, policy).getFamilyCellMap().values().forEach(cells::addAll);
        return HBaseExecutor.toEntity(sorted(cells), type);
    }

    private static Result sorted(final List<Cell> cells) {
        final List<Cell> sorted = new ArrayList<>(cells);
        sorted.sort(CellComparator.getInstance());
        return Result.create(sorted);
    }

    private static Cell cell(final String family, final String column, final long version, final String value) {
        return new KeyValue(Bytes.toBytes("row"), Bytes.toBytes(family), Bytes.toBytes(column), version, Bytes.toBytes(value));
    }

    public static class Keyed {
        private String id = "row";

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }
    }

    @ColumnFamily("cf")
    public static class Order extends Keyed {
        public Address shipping;
        public Contact contact;
    }

    public static class Address {
        public String id;
        public String contact;
    }

    public static class Contact {
        public String email;
    }

    public static class Profile {
        public String name;
    }

    public static class Parent extends Keyed {
        public String name;
        @ColumnFamily("name")
        public Profile profile;
    }

    public static class WithBadge extends Keyed {
        @ColumnFamily("profile")
        @Column(name = "profile")
        public String badge;
        public Profile profile;
    }

    public static class Shared extends Keyed {
        @ColumnFamily("user_name")
        public Contact contact;
        @ColumnFamily("user_name")
        public Profile profile;
        public String userName;
    }

    @ColumnFamily("cf")
    public static class Migration extends Keyed {
        public String userName;
        public HBaseColumn<String> currentStatus;
        public int totalCount;
        public HBaseColumn<Integer> itemCount;
        public List<HBaseColumn<Integer>> savedValues;
        public Map<Long, HBaseColumn<Integer>> valueMap;
    }

    public static class Contacts {
        public Migration home;
        public Migration work;
    }
}
