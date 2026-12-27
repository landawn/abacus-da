/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.hbase;

import static org.junit.jupiter.api.Assertions.assertAll;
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
import java.util.Arrays;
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
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.da.hbase.annotation.ColumnFamily;
import com.landawn.abacus.util.HBaseColumn;
import com.landawn.abacus.util.NamingPolicy;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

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

    @Data
    @ColumnFamily("f")
    public static class ConflictingCount {
        @Id
        private String id;
        @Column("count")
        private Long total;
        private String count;
    }

    @Test
    void aColumnNameThatTwoPropertiesShareIsReadIntoTheOneThatDeclaresIt() {
        final ConflictingCount entity = new ConflictingCount();
        entity.setId("row");
        entity.setCount("many");

        final List<Cell> cells = AnyPut.create(entity).val().getFamilyCellMap().firstEntry().getValue();
        // The cell belongs to total by its @Column, so text that is no number is not silently dropped.
        assertThrows(NumberFormatException.class, () -> HBaseExecutor.toEntity(Result.create(cells), ConflictingCount.class));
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

    // --- Cross-family & same-family naming-variant routing ---

    @Test
    void namingVariantQualifierClaimedInAnotherFamilyIsStillReadBack() {
        final CrossFamilyColumnEntity source = new CrossFamilyColumnEntity("r1", "legacy", "first");
        assertAll(Arrays.stream(NamingPolicy.values()).map(policy -> (Executable) () -> {
            final CrossFamilyColumnEntity back = roundTrip(source, CrossFamilyColumnEntity.class, policy);
            assertEquals("legacy", back.getLegacyName(), policy.name());
            assertEquals("first", back.getFirstName(), policy.name());
        }));
    }

    @Test
    void namingVariantFamilyClaimedByEarlierExplicitFamilyOrNestedBeanIsStillReadBack() {
        final CrossFamilyScalarEntity scalar = new CrossFamilyScalarEntity("r2", "o", "a@b.c");
        final CrossFamilyNestedEntity nested = new CrossFamilyNestedEntity("r3", new FirstNameBean("John"), "John Smith");

        assertAll(Arrays.stream(NamingPolicy.values()).flatMap(policy -> Arrays.stream(new Executable[] { () -> {
            final CrossFamilyScalarEntity back = roundTrip(scalar, CrossFamilyScalarEntity.class, policy);
            assertEquals("o", back.getOther(), policy.name());
            assertEquals("a@b.c", back.getEmailAddress(), policy.name());
        }, () -> {
            final CrossFamilyNestedEntity back = roundTrip(nested, CrossFamilyNestedEntity.class, policy);
            assertEquals("John Smith", back.getFullName(), policy.name());
            assertNotNull(back.getPrimary(), policy.name());
            assertEquals("John", back.getPrimary().getFirstName(), policy.name());
        } })));
    }

    @Test
    void namingVariantQualifierNeverDisplacesExplicitColumnOrNestedCellOfSameFamily() {
        final SameFamilyColumnEntity explicit = HBaseExecutor.toEntity(rowOf("r4", "cf", "first_name", "explicit", "firstName", "camel"),
                SameFamilyColumnEntity.class);
        assertAll(() -> assertEquals("explicit", explicit.getLegacyName()), () -> assertEquals("camel", explicit.getFirstName()));

        final NestedQualifierEntity source = new NestedQualifierEntity("r5", "l", new SnakeNamedBean("nested", "x"), "top");
        assertAll(Arrays.stream(new NamingPolicy[] { NamingPolicy.CAMEL_CASE, NamingPolicy.NO_CHANGE }).map(policy -> (Executable) () -> {
            final NestedQualifierEntity back = roundTrip(source, NestedQualifierEntity.class, policy);
            assertEquals("l", back.getLegacy(), policy.name());
            assertEquals("top", back.getUserName(), policy.name());
            assertEquals("nested", back.getInner().getUser_name(), policy.name());
            assertEquals("x", back.getInner().getA(), policy.name());
        }));
    }

    @Test
    void scalarFamilyVariantDoesNotDisplaceOnlyEntryOrRoutingBetweenNestedBeans() {
        final OnlyFallbackNestedEntity source = new OnlyFallbackNestedEntity("v1", new PersonName("John", "Smith", "js"), "p1", "p2", "info");
        final OnlyFallbackNestedLateEntity late = new OnlyFallbackNestedLateEntity("v2", "p0", "info", new PersonName("Ann", "Lee", "al"), "p1", "p2");

        assertAll(Arrays.stream(NamingPolicy.values()).flatMap(policy -> Arrays.stream(new Executable[] { () -> {
            final OnlyFallbackNestedEntity back = roundTrip(source, OnlyFallbackNestedEntity.class, policy);
            assertNotNull(back.getX(), policy.name());
            assertEquals("John", back.getX().getFirstName(), policy.name());
            assertEquals("Smith", back.getX().getLastName(), policy.name());
            assertEquals("js", back.getX().getUserName(), policy.name());
            assertEquals("p1", back.getP1(), policy.name());
            assertEquals("p2", back.getP2(), policy.name());
        }, () -> {
            final OnlyFallbackNestedLateEntity back = roundTrip(late, OnlyFallbackNestedLateEntity.class, policy);
            assertNotNull(back.getX(), policy.name());
            assertEquals("Ann", back.getX().getFirstName(), policy.name());
            assertEquals("al", back.getX().getUserName(), policy.name());
            assertEquals("p0", back.getP0(), policy.name());
        } })));

        final TwoNestedBeansEntity two = new TwoNestedBeansEntity("v3", new SnakeNamedBean("first-un", "first-a"), new PersonName("Bob", "Ray", "second-un"),
                "info");
        assertAll(Arrays.stream(new NamingPolicy[] { NamingPolicy.CAMEL_CASE, NamingPolicy.NO_CHANGE }).map(policy -> (Executable) () -> {
            final TwoNestedBeansEntity back = roundTrip(two, TwoNestedBeansEntity.class, policy);
            assertEquals("first-un", back.getFirst().getUser_name(), policy.name());
            assertEquals("first-a", back.getFirst().getA(), policy.name());
            assertEquals("second-un", back.getSecond().getUserName(), policy.name());
            assertEquals("Bob", back.getSecond().getFirstName(), policy.name());
            assertEquals("info", back.getInfoData(), policy.name());
        }));
    }

    @Test
    void columnPropertyAndNestedBeanWithoutFixedFamilyReadBackUnderRegisteredFamilyVariant() {
        final ColumnVariantEntity column = new ColumnVariantEntity("c2", "o", "un");
        final NestedVariantEntity nested = new NestedVariantEntity("c3", "o", new PersonName("John", "Smith", "js"));

        assertAll(Arrays.stream(NamingPolicy.values()).flatMap(policy -> Arrays.stream(new Executable[] { () -> {
            final ColumnVariantEntity back = roundTrip(column, ColumnVariantEntity.class, policy);
            assertEquals("o", back.getOther(), policy.name());
            assertEquals("un", back.getUserName(), policy.name());
        }, () -> {
            final NestedVariantEntity back = roundTrip(nested, NestedVariantEntity.class, policy);
            assertEquals("o", back.getOther(), policy.name());
            assertNotNull(back.getUserName(), policy.name());
            assertEquals("John", back.getUserName().getFirstName(), policy.name());
            assertEquals("Smith", back.getUserName().getLastName(), policy.name());
            assertEquals("js", back.getUserName().getUserName(), policy.name());
        } })));
    }

    @Test
    void cellWrittenByAnotherPropertyAndContestedCellsPreserveRouting() {
        final SharedQualifierEntity shared = new SharedQualifierEntity("c4", "o", new QHolder("nq"), "un");
        assertAll(Arrays.stream(NamingPolicy.values()).filter(policy -> policy != NamingPolicy.SNAKE_CASE).map(policy -> (Executable) () -> {
            final SharedQualifierEntity back = roundTrip(shared, SharedQualifierEntity.class, policy);
            assertEquals("o", back.getOther(), policy.name());
            assertEquals("nq", back.getNested().getQ(), policy.name());
            assertEquals("un", back.getUserName(), policy.name());
        }));

        final Result row = rowOf("c7", "info_data", "USER_NAME", "v", "a", "x");
        final OwnNameFamilyEntity back = HBaseExecutor.toEntity(row, OwnNameFamilyEntity.class);
        final OwnNameFamilyReversedEntity reversed = HBaseExecutor.toEntity(row, OwnNameFamilyReversedEntity.class);
        assertAll(() -> assertEquals("v", back.getFirst() == null ? null : back.getFirst().getUser_name()),
                () -> assertNull(back.getSecond() == null ? null : back.getSecond().getUserName()),
                () -> assertEquals("x", back.getFirst() == null ? null : back.getFirst().getA()),
                () -> assertEquals("v", reversed.getSecond() == null ? null : reversed.getSecond().getUserName()),
                () -> assertNull(reversed.getFirst() == null ? null : reversed.getFirst().getUser_name()),
                () -> assertEquals("x", reversed.getFirst() == null ? null : reversed.getFirst().getA()));
    }

    @Test
    void cellListedOnlyForOrSharedWithRowKeyRoutesToActualWriter() {
        final RowKeyVariantEntity back = HBaseExecutor.toEntity(rowOf("r1", "addr", "ID", "v", "street", "s"), RowKeyVariantEntity.class);
        assertAll(() -> assertEquals("r1", back.getId()), () -> assertNotNull(back.getAddr()), () -> assertEquals("v", back.getAddr().getId()),
                () -> assertEquals("s", back.getAddr().getStreet()));

        final RowKeyVariantEntity source = new RowKeyVariantEntity("xv", new IdStreet("child-id", "st"), "r2");
        assertAll(Arrays.stream(NamingPolicy.values()).map(policy -> (Executable) () -> {
            final RowKeyVariantEntity read = roundTrip(source, RowKeyVariantEntity.class, policy);
            assertEquals("r2", read.getId(), policy.name());
            assertEquals("xv", read.getX(), policy.name());
            assertEquals("child-id", read.getAddr().getId(), policy.name());
            assertEquals("st", read.getAddr().getStreet(), policy.name());
        }));

        final RowKeySharedCellEntity sharedRowKey = new RowKeySharedCellEntity("xv", "rk", "v");
        assertAll(Arrays.stream(NamingPolicy.values()).map(policy -> (Executable) () -> {
            final RowKeySharedCellEntity read = roundTrip(sharedRowKey, RowKeySharedCellEntity.class, policy);
            assertEquals("rk", read.getUserName(), policy.name());
            assertEquals("xv", read.getX(), policy.name());
            assertEquals("v", read.getUserNAME(), policy.name());
        }));
    }

    @Test
    void nestedBeanQualifierVariantsSingleCellColumnAndContestedNestedOwners() {
        final Result result = sorted(
                List.of(cell("other", "primaryName", 1, "top"), cell("cfq", "primary_name", 1, "alice"), cell("cfq", "nb", 1, "{\"deep\":\"d\"}")));
        final NestedQualifierByColumnEntity restored = HBaseExecutor.toEntity(result, NestedQualifierByColumnEntity.class);
        assertEquals("top", restored.getPrimaryName());
        assertEquals("alice", restored.getPrimaryNameBean().getValue());
        assertEquals("d", restored.getNestedBlob().getDeep());

        final NestedQualifierByColumnEntity source = new NestedQualifierByColumnEntity("rq1", "top", new NameHolder("alice"), new InnerBean("d"));
        final AnyPut put = AnyPut.create(source);
        boolean singleCellFound = false;
        for (final List<Cell> cells : put.val().getFamilyCellMap().values()) {
            for (final Cell cell : cells) {
                if ("nb".equals(Bytes.toString(cell.getQualifierArray(), cell.getQualifierOffset(), cell.getQualifierLength()))) {
                    singleCellFound = true;
                    assertTrue(Bytes.toString(cell.getValueArray(), cell.getValueOffset(), cell.getValueLength()).contains("d"));
                }
            }
        }
        assertTrue(singleCellFound);

        final Result unknownRes = sorted(List.of(cell("other2", "primaryName", 1, "top"), cell("cfu", "dz", 1, "dv"), cell("cfu", "primary_name", 1, "pv")));
        final NestedQualifierUnknownEntity unknownRestored = HBaseExecutor.toEntity(unknownRes, NestedQualifierUnknownEntity.class);
        assertEquals("top", unknownRestored.getPrimaryName());
        assertEquals("dv", unknownRestored.getDeepHolder().getZ());

        final PropFamilyNestedQualifierEntity dropped = HBaseExecutor.toEntity(sorted(List.of(cell("cf3", "deep_holder", 1, "v"))),
                PropFamilyNestedQualifierEntity.class);
        assertNull(dropped.getDeepHolder());

        final FixedFamilyHolder fixed = HBaseExecutor
                .toEntity(sorted(List.of(cell("cff", "plain", 1, "p"), cell("cff", "fx", 1, "fv"), cell("cff", "foo_bar", 1, "fb"))), FixedFamilyHolder.class);
        assertEquals("p", fixed.getInner().getPlain());
        assertEquals("fv", fixed.getInner().getLabeled());
        assertEquals("fb", fixed.getInner().getFoo_bar());

        final ContestedNestedEntity contested = HBaseExecutor.toEntity(
                sorted(List.of(cell("cfc", "sc", 1, "sv"), cell("cfc", "note", 1, "nv"), cell("cfc", "qa", 1, "av"), cell("cfc", "q", 1, "shared"))),
                ContestedNestedEntity.class);
        assertEquals("sv", contested.getLabeledScalar());
        assertEquals("nv", contested.getNote());
        assertEquals("av", contested.getBeanA().getA());
        assertEquals("shared", contested.getBeanB().getQ());
        assertNull(contested.getBeanC());
    }

    @Test
    void qualifierVariantClaimsOnScalarAndBeanOwnedFamilies() {
        final VariantClaimEntity scalarClaim = new VariantClaimEntity("rq2", "first", "second");
        final VariantClaimEntity scalarRestored = roundTrip(scalarClaim, VariantClaimEntity.class, NamingPolicy.CAMEL_CASE);
        assertEquals("first", scalarRestored.getFoo_bar());
        assertEquals("second", scalarRestored.getFooBar());

        final ClaimAcceptedEntity accepted = new ClaimAcceptedEntity("rq3", new NameHolder("held"), "fbv", "ev");
        final ClaimAcceptedEntity acceptedRestored = roundTrip(accepted, ClaimAcceptedEntity.class, NamingPolicy.CAMEL_CASE);
        assertEquals("held", acceptedRestored.getFoo_bar().getValue());
        assertEquals("fbv", acceptedRestored.getFooBar());
        assertEquals("ev", acceptedRestored.getExtra());

        final ClaimRejectedEntity rejected = new ClaimRejectedEntity("rq4", new NameHolder("held"), "fbv", new PlainHolder("wv"));
        final ClaimRejectedEntity rejectedRestored = roundTrip(rejected, ClaimRejectedEntity.class, NamingPolicy.CAMEL_CASE);
        assertEquals("held", rejectedRestored.getFoo_bar().getValue());
        assertEquals("fbv", rejectedRestored.getFooBar());
        assertEquals("wv", rejectedRestored.getExtraBean().getW());
    }

    @Test
    void nestedQualifierRoutingRespectsExplicitNamesExactMatchesAndSharedFlattenedFamilies() {
        final RoutingParent exact = HBaseExecutor.toEntity(sorted(List.of(cell("info", "exact_q", 1, "title"))), RoutingParent.class);
        assertEquals("title", exact.nestedExact.titled);
        assertNull(exact.exactQ);
        assertNull(exact.otherTitle);
        assertNull(HBaseExecutor.toEntity(sorted(List.of(cell("info", "missing", 1, "v"))), RoutingParent.class).nestedExact);

        final RoutingParent collision = HBaseExecutor.toEntity(sorted(List.of(cell("shared", "user_name", 1, "user"))), RoutingParent.class);
        assertEquals("user", collision.nestedCollision.user_name);
        assertNull(collision.nestedCollision.userName);

        final RoutingParent emptyQualParent = HBaseExecutor
                .toEntity(sorted(List.of(cell("street_name", "", 1, "name"), cell("street_name", "street", 1, "road"))), RoutingParent.class);
        assertEquals("name", emptyQualParent.streetName);
        assertEquals("road", emptyQualParent.address.street);

        final RoutingParent scalarExact = HBaseExecutor.toEntity(sorted(List.of(cell("account_name", "", 1, "first"))), RoutingParent.class);
        assertEquals("first", scalarExact.account_name);
        assertNull(scalarExact.accountName);

        for (final String name : List.of("emailAddress", "EmailAddress", "EMAIL_ADDRESS", "email-address")) {
            final RoutingParent row = HBaseExecutor.toEntity(sorted(List.of(cell("details", name, 1, "alias"))), RoutingParent.class);
            assertEquals("alias", row.details.emailAddress, name);
            assertNull(row.details.email_address, name);
        }

        final RoutingParent explicitCol = HBaseExecutor.toEntity(sorted(List.of(cell("details", "explicit_col", 1, "title"))), RoutingParent.class);
        assertEquals("title", explicitCol.details.titled);
        final RoutingParent exactEmail = HBaseExecutor.toEntity(sorted(List.of(cell("details", "email_address", 1, "exact"))), RoutingParent.class);
        assertEquals("exact", exactEmail.details.email_address);
        assertNull(exactEmail.details.emailAddress);

        final OwnerParent owner = HBaseExecutor.toEntity(sorted(List.of(cell("info", "city_code", 1, "SFO"), cell("info", "street", 1, "Market"))),
                OwnerParent.class);
        assertEquals("SFO", owner.primary.city);
        assertEquals("Market", owner.secondary.street);
    }

    @Test
    void nestedBeanQualifierAndContestedOwnersHandleVariantFamiliesSelfNamedChildrenAndEmptyQualifiers() {
        final Result variantFamilyRow = sorted(
                List.of(cell("user_profile", "user_name", 1, "nested-user"), cell("user_profile", "other_field", 1, "nested-other"),
                        cell("user_profile", "userName", 1, "top-user"), cell("other", "user_name", 1, "other-user")));
        final VariantFamilyQualifierParent variantParent = HBaseExecutor.toEntity(variantFamilyRow, VariantFamilyQualifierParent.class);
        assertEquals("other-user", variantParent.user_name);
        assertEquals("top-user", variantParent.userName);
        assertNotNull(variantParent.userProfile);
        assertEquals("nested-user", variantParent.userProfile.userName);
        assertEquals("nested-other", variantParent.userProfile.otherField);

        final Result selfNamedRow = sorted(List.of(cell("cf", "foo", 1, "from-foo")));
        final DirectFlattenedContestedParent directContested = HBaseExecutor.toEntity(selfNamedRow, DirectFlattenedContestedParent.class);
        assertNotNull(directContested.foo);
        assertEquals("from-foo", directContested.foo.foo);
        assertNull(directContested.other);

        final Result multiNestedRow = sorted(List.of(cell("cf", "shared", 1, "winner")));
        final MultiNestedContestedParent multiNested = HBaseExecutor.toEntity(multiNestedRow, MultiNestedContestedParent.class);
        assertNull(multiNested.first);
        assertNull(multiNested.second);
        assertNotNull(multiNested.third);
        assertEquals("winner", multiNested.third.shared);
        assertNull(multiNested.fourth);

        final Result emptyContestedRow = sorted(List.of(cell("user_name", "", 1, "scalar-val"), cell("user_name", "email", 1, "a@b.c")));
        final ContestedEmptyQualifierParent emptyContested = HBaseExecutor.toEntity(emptyContestedRow, ContestedEmptyQualifierParent.class);
        assertNotNull(emptyContested.userName);
        assertEquals("a@b.c", emptyContested.userName.email);
        assertEquals("scalar-val", emptyContested.user_name);

        final Result propFamilyRow = sorted(List.of(cell("cfp", "propVal", 1, "pv")));
        final PropFamilyChildParent propFamilyParent = HBaseExecutor.toEntity(propFamilyRow, PropFamilyChildParent.class);
        assertNotNull(propFamilyParent.child);
        assertEquals("pv", propFamilyParent.child.propVal);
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

    @Test
    void explicitColumnNameTakesPrecedenceOverAPropertyOfThatName() {
        for (final NamingPolicy policy : List.of(NamingPolicy.UPPER_CAMEL_CASE, NamingPolicy.SCREAMING_SNAKE_CASE)) {
            final AliasFirst first = roundTrip(new AliasFirst("F", "N"), AliasFirst.class, policy);
            assertEquals("F", first.alias, policy.name());
            assertEquals("N", first.name, policy.name());

            final AliasLast last = roundTrip(new AliasLast("N", "F"), AliasLast.class, policy);
            assertEquals("F", last.alias, policy.name());
            assertEquals("N", last.name, policy.name());

            final AliasHolder holder = new AliasHolder();
            holder.first = new AliasFirst("F", "N");
            holder.last = new AliasLast("N", "F");
            final AliasHolder read = roundTrip(holder, AliasHolder.class, policy);
            assertEquals("F", read.first.alias, policy.name());
            assertEquals("N", read.first.name, policy.name());
            assertEquals("F", read.last.alias, policy.name());
            assertEquals("N", read.last.name, policy.name());
        }
    }

    @Test
    void explicitColumnNameReadsItsOwnCellWhenOnlyItWasWritten() {
        final AliasFirst first = roundTrip(new AliasFirst("F", null), AliasFirst.class, NamingPolicy.CAMEL_CASE);
        assertEquals("F", first.alias);
        assertNull(first.name);

        final AliasHolder holder = new AliasHolder();
        holder.first = new AliasFirst("F", null);
        final AliasHolder read = roundTrip(holder, AliasHolder.class, NamingPolicy.CAMEL_CASE);
        assertEquals("F", read.first.alias);
        assertNull(read.first.name);
    }

    @Test
    void cellWrittenByOnlyOnePropertyStillGoesToThatProperty() {
        for (final String spelling : List.of("Name", "NAME")) {
            final AliasFirst first = HBaseExecutor.toEntity(sorted(List.of(cell("cf", spelling, 1L, "N"))), AliasFirst.class);
            assertNull(first.alias, spelling);
            assertEquals("N", first.name, spelling);

            final AliasHolder holder = HBaseExecutor.toEntity(sorted(List.of(cell("last", spelling, 1L, "N"))), AliasHolder.class);
            assertNull(holder.last.alias, spelling);
            assertEquals("N", holder.last.name, spelling);
        }
    }

    @ColumnFamily("cf")
    public static class AliasFirst extends Keyed {
        @Column(name = "name")
        public String alias;
        public String name;

        public AliasFirst() {
        }

        AliasFirst(final String alias, final String name) {
            this.alias = alias;
            this.name = name;
        }
    }

    @ColumnFamily("cf")
    public static class AliasLast extends Keyed {
        public String name;
        @Column(name = "name")
        public String alias;

        public AliasLast() {
        }

        AliasLast(final String name, final String alias) {
            this.name = name;
            this.alias = alias;
        }
    }

    public static class AliasHolder extends Keyed {
        @ColumnFamily("first")
        public AliasFirst first;
        @ColumnFamily("last")
        public AliasLast last;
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

    private static Result rowOf(final String row, final String family, final String... qualifierValuePairs) {
        final byte[] rowBytes = Bytes.toBytes(row);
        final List<Cell> cells = new ArrayList<>();
        for (int i = 0; i < qualifierValuePairs.length; i += 2) {
            cells.add(new KeyValue(rowBytes, Bytes.toBytes(family), Bytes.toBytes(qualifierValuePairs[i]), Bytes.toBytes(qualifierValuePairs[i + 1])));
        }
        return sorted(cells);
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class FirstNameBean {
        private String firstName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class SnakeNamedBean {
        private String user_name;
        private String a;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PersonName {
        private String firstName;
        private String lastName;
        private String userName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class CrossFamilyColumnEntity {
        @Id
        private String id;
        @ColumnFamily("a")
        @Column("first_name")
        private String legacyName;
        @ColumnFamily("b")
        private String firstName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class CrossFamilyScalarEntity {
        @Id
        private String id;
        @ColumnFamily("email_address")
        private String other;
        private String emailAddress;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class CrossFamilyNestedEntity {
        @Id
        private String id;
        @ColumnFamily("full_name")
        private FirstNameBean primary;
        private String fullName;
    }

    @Data
    @NoArgsConstructor
    @ColumnFamily("cf")
    public static class SameFamilyColumnEntity {
        @Id
        private String id;
        private String firstName;
        @Column("first_name")
        private String legacyName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class NestedQualifierEntity {
        @Id
        private String id;
        @ColumnFamily("a")
        @Column("user_name")
        private String legacy;
        @ColumnFamily("b")
        private SnakeNamedBean inner;
        @ColumnFamily("b")
        private String userName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OnlyFallbackNestedEntity {
        @Id
        private String id;
        @ColumnFamily("info_data")
        private PersonName x;
        @ColumnFamily("info_data")
        @Column("x")
        private String p1;
        @ColumnFamily("info_data")
        @Column("X")
        private String p2;
        private String infoData;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OnlyFallbackNestedLateEntity {
        @Id
        private String id;
        @ColumnFamily("info_data")
        @Column("q")
        private String p0;
        private String infoData;
        @ColumnFamily("info_data")
        private PersonName x;
        @ColumnFamily("info_data")
        @Column("x")
        private String p1;
        @ColumnFamily("info_data")
        @Column("X")
        private String p2;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class TwoNestedBeansEntity {
        @Id
        private String id;
        @ColumnFamily("info_data")
        private SnakeNamedBean first;
        @ColumnFamily("info_data")
        private PersonName second;
        private String infoData;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ColumnVariantEntity {
        @Id
        private String id;
        @ColumnFamily("user_name")
        private String other;
        @Column("q")
        private String userName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class NestedVariantEntity {
        @Id
        private String id;
        @ColumnFamily("user_name")
        private String other;
        private PersonName userName;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class QHolder {
        private String q;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class SharedQualifierEntity {
        @Id
        private String id;
        @ColumnFamily("user_name")
        private String other;
        @ColumnFamily("user_name")
        private QHolder nested;
        @Column("q")
        private String userName;
    }

    @Data
    @NoArgsConstructor
    public static class OwnNameFamilyEntity {
        @Id
        private String id;
        @ColumnFamily("info_data")
        private SnakeNamedBean first;
        @ColumnFamily("info_data")
        private PersonName second;
        private String info_data;
    }

    @Data
    @NoArgsConstructor
    public static class OwnNameFamilyReversedEntity {
        @Id
        private String id;
        @ColumnFamily("info_data")
        private PersonName second;
        @ColumnFamily("info_data")
        private SnakeNamedBean first;
        private String info_data;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class IdStreet {
        private String id;
        private String street;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class RowKeyVariantEntity {
        @ColumnFamily("g")
        @Column("ID")
        private String x;
        private IdStreet addr;
        @Id
        @ColumnFamily("addr")
        private String id;
    }

    public static class RowKeySharedCellEntity {
        @ColumnFamily("user_name")
        private String x;
        @Id
        @Column("k")
        private String userName;
        @Column("k")
        private String userNAME;

        public RowKeySharedCellEntity() {
        }

        RowKeySharedCellEntity(final String x, final String userName, final String userNAME) {
            this.x = x;
            this.userName = userName;
            this.userNAME = userNAME;
        }

        public String getX() {
            return x;
        }

        public void setX(final String x) {
            this.x = x;
        }

        public String getUserName() {
            return userName;
        }

        public void setUserName(final String userName) {
            this.userName = userName;
        }

        public String getUserNAME() {
            return userNAME;
        }

        public void setUserNAME(final String userNAME) {
            this.userNAME = userNAME;
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class NameHolder {
        @Column("primary_name")
        private String value;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class InnerBean {
        private String deep;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @ColumnFamily("cfq")
    public static class NestedQualifierByColumnEntity {
        private String id;
        @ColumnFamily("other")
        private String primaryName;
        private NameHolder primaryNameBean;
        @Column("nb")
        private InnerBean nestedBlob;
    }

    @Data
    @NoArgsConstructor
    public static class DeepHolder {
        @Column("dz")
        private String z;
    }

    @Data
    @NoArgsConstructor
    @ColumnFamily("cfu")
    public static class NestedQualifierUnknownEntity {
        @ColumnFamily("other2")
        private String primaryName;
        private DeepHolder deepHolder;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PlainHolder {
        private String w;
    }

    @Data
    @NoArgsConstructor
    public static class PropFamilyNestedQualifierEntity {
        @ColumnFamily("o3")
        private String deep_holder;
        @ColumnFamily("cf3")
        private DeepHolder deepHolder;
        private PlainHolder otherHolder;
    }

    @Data
    @NoArgsConstructor
    public static class InnerDeeper {
        private String leaf;
    }

    @Data
    @NoArgsConstructor
    @ColumnFamily("cfi")
    public static class FixedFamilyInner {
        private String plain;
        @Column("fx")
        private String labeled;
        private String foo_bar;
        private String fooBar;
        private InnerDeeper deeper;
    }

    @Data
    @NoArgsConstructor
    @ColumnFamily("cff")
    public static class FixedFamilyHolder {
        private FixedFamilyInner inner;
    }

    @Data
    @NoArgsConstructor
    public static class BeanA {
        @Column("qa")
        private String a;
    }

    @Data
    @NoArgsConstructor
    public static class BeanB {
        @Column("q")
        private String q;
    }

    @Data
    @NoArgsConstructor
    public static class BeanC {
        @Column("q")
        private String q;
    }

    @Data
    @NoArgsConstructor
    public static class BeanQ {
        @Column("qq")
        private String qq;
    }

    @Data
    @NoArgsConstructor
    @ColumnFamily("cfc")
    public static class ContestedNestedEntity {
        private BeanA beanA;
        private BeanB beanB;
        private BeanC beanC;
        private BeanQ beanQ;
        @Column("sc")
        private String labeledScalar;
        private String note;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class VariantClaimEntity {
        private String id;
        private String foo_bar;
        private String fooBar;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ClaimAcceptedEntity {
        private String id;
        private NameHolder foo_bar;
        private String fooBar;
        @ColumnFamily("foo_bar")
        private String extra;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ClaimRejectedEntity {
        private String id;
        private NameHolder foo_bar;
        private String fooBar;
        @ColumnFamily("foo_bar")
        private PlainHolder extraBean;
    }

    @Data
    public static class RoutingAddress {
        private String street;
    }

    @Data
    public static class RoutingExact {
        @Column("exact_q")
        private String titled;
    }

    @Data
    public static class RoutingCollision {
        private String userName;
        private String user_name;
    }

    @Data
    @ColumnFamily("fam")
    public static class FixedFamilyNested {
        @Column("explicit_col")
        private String titled;
        private String emailAddress;
        private String email_address;
    }

    @Data
    public static class RoutingParent {
        @ColumnFamily("street_name")
        private RoutingAddress address;
        private String streetName;
        private String account_name;
        private String accountName;
        @ColumnFamily("other")
        @Column(name = "exact_q")
        private String otherTitle;
        @ColumnFamily("shared")
        private RoutingCollision nestedCollision;
        @ColumnFamily("info")
        private RoutingExact nestedExact;
        @ColumnFamily("info")
        private String exactQ;
        private FixedFamilyNested details;
    }

    @Data
    public static class OwnerCity {
        @Column("city_code")
        private String city;
    }

    @Data
    @ColumnFamily("info")
    public static class OwnerParent {
        private OwnerCity primary;
        private RoutingAddress secondary;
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

    public static class VariantFamilyNestedChild {
        public String otherField;
        public String userName;
    }

    public static class VariantFamilyQualifierParent extends Keyed {
        @ColumnFamily("other")
        public String user_name;
        @ColumnFamily("user_profile")
        @Column("blob")
        public VariantFamilyNestedChild blobChild;
        public VariantFamilyNestedChild userProfile;
        @ColumnFamily("user_profile")
        public String userName;
    }

    public static class FooChild {
        public String foo;
    }

    @ColumnFamily("cf")
    public static class DirectFlattenedContestedParent extends Keyed {
        public FooChild foo;
        public FooChild other;
    }

    public static class SharedOnlyChild {
        public String shared;
    }

    @ColumnFamily("cf")
    public static class MultiNestedContestedParent extends Keyed {
        public Contact first;
        public Profile second;
        public SharedOnlyChild third;
        public SharedOnlyChild fourth;
    }

    public static class ContestedEmptyQualifierParent extends Keyed {
        public Contact userName;
        public String user_name;
        public String USER_NAME;
    }

    public static class PropFamilyChild {
        @ColumnFamily("inner_cf")
        public String propVal;
    }

    @ColumnFamily("cfp")
    public static class PropFamilyChildParent extends Keyed {
        public PropFamilyChild child;
    }
}
