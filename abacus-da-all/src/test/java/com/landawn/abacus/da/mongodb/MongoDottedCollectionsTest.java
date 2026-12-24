package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.bson.Document;
import org.bson.types.Binary;
import org.junit.jupiter.api.Test;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.da.DottedPaths;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableSet;

import lombok.Data;

@SuppressWarnings("serial")
class MongoDottedCollectionsTest {
    @Test
    void nullDottedValueStillCreatesTheInheritedElement() {
        final Directory directory = MongoDBBase.toEntity(new Document("branches.name", null), Directory.class);

        assertEquals(1, directory.branches.size());
        assertNull(directory.branches.getFirst().name);
    }

    @Test
    void dottedFieldsAreConvertedAndAssignedInOnePass() {
        final class CountedDocument extends Document {
            int visits;

            @Override
            public Set<Map.Entry<String, Object>> entrySet() {
                visits++;
                return super.entrySet();
            }
        }

        final CountedDocument row = new CountedDocument();
        row.append("branches.name", "Ada").append("members.name", "Lin");
        final Directory directory = MongoDBBase.toEntity(row, Directory.class);

        assertEquals("Ada", directory.branches.getFirst().name);
        assertEquals("Lin", directory.members.getFirst().name);
        assertEquals(1, row.visits);
    }

    @Test
    void siblingFieldsUpdateOneMemberAndPreserveItsHashLookup() {
        final Document values = new Document("members.name", "Ada").append("members.count", 7).append("members.bytes", new Binary(new byte[] { 3, 4 }));
        final Directory directory = MongoDBBase.toEntity(values, Directory.class);

        assertEquals(1, directory.members.size());
        final Detail member = directory.members.getFirst();
        assertEquals("Ada", member.name);
        assertEquals(7, member.count);
        assertArrayEquals(new byte[] { 3, 4 }, member.payload);
        // The member's hash includes the values assigned by the second and third fields.
        assertTrue(directory.members.contains(member));
    }

    @Data
    public static class Measurement {
        private Number amount;
        private List<Number> samples;

        public Measurement() {
        }

        Measurement(final Number amount) {
            this.amount = amount;
        }
    }

    @Data
    @Entity
    @AccessFieldByMethod
    public static class Measurements {
        private Set<Measurement> values;
        private List<Measurement> list;
        private Set<Measurement> existing = new LinkedHashSet<>(List.of(new Measurement(2d), new Measurement(1d)));
        private final Set<Measurement> readOnly = new LinkedHashSet<>(List.of(new Measurement(2d)));
    }

    @Test
    void dottedPathsKeepTheScaleOfSetMembersIncludingReadOnlyIntermediates() {
        final Document fields = new Document("values.amount", "1.00").append("values.samples", List.of("1.00"))
                .append("list.amount", "1.00")
                .append("list.samples", List.of("1.00"))
                .append("existing.amount", "1.00")
                .append("readOnly.amount", "1.00");
        final Measurements row = MongoDBBase.toEntity(fields, Measurements.class);
        final BigDecimal exact = new BigDecimal("1.00");
        final Measurement value = row.getValues().iterator().next();
        assertEquals(exact, value.getAmount());
        assertEquals(List.of(exact), value.getSamples());
        assertEquals(Set.of(new Measurement(exact), new Measurement(1d)), row.getExisting());
        assertEquals(Set.of(new Measurement(exact)), row.getReadOnly());
        assertEquals(1d, row.getList().getFirst().getAmount());
        assertEquals(List.of(1d), row.getList().getFirst().getSamples());
    }

    @Test
    void changingTheFirstPriorityRestoresQueueOrder() {
        final Inbox inbox = MongoDBBase.toEntity(new Document("tasks.count", 9), Inbox.class);

        assertEquals(2, inbox.tasks.remove().count);
        assertEquals(9, inbox.tasks.remove().count);
        assertTrue(inbox.tasks.isEmpty());
    }

    public static class Inbox {
        public PriorityQueue<Detail> tasks = new PriorityQueue<>(Comparator.comparingInt(Detail::getCount));

        public Inbox() {
            for (int i = 1; i <= 2; i++) {
                final Detail task = new Detail();
                task.setCount(i);
                tasks.add(task);
            }
        }
    }

    @Test
    void anExistingCustomSetIsUpdatedThroughTheResolvedElement() {
        final Existing directory = MongoDBBase.toEntity(new Document("members.count", 9).append("members.name", "Lin"), Existing.class);

        assertEquals(1, directory.members.size());
        final Detail member = directory.members.getFirst();
        assertEquals(9, member.count);
        assertEquals("Lin", member.name);
        assertTrue(directory.members.contains(member));
    }

    @Test
    void nestedInheritedSetsReindexTheChangedChildAndItsParent() {
        final Directory directory = MongoDBBase.toEntity(new Document("groups.members.count", 3).append("groups.members.name", "Ada"), Directory.class);
        assertEquals(1, directory.groups.size());
        final Group group = directory.groups.getFirst();
        assertEquals(1, group.members.size());
        final Detail member = group.members.getFirst();
        assertEquals(3, member.count);
        assertEquals("Ada", member.name);
        // Group hashes its members, so changing a leaf affects both hash tables.
        assertTrue(group.members.contains(member));
        assertTrue(directory.groups.contains(group));
    }

    @Test
    void inheritedSetUpdateCannotMergeTwoMapKeys() {
        final var directory = new IndexedDirectory();
        final var groups = directory.groups.iterator();
        final var changed = groups.next();
        final var member = changed.members.getFirst();
        final int first = member.count;
        final int second = groups.next().members.getFirst().count;
        // Inspect the same directory after failure. MongoDB.toEntity discards the failed bean.
        final var path = DottedPaths.resolve(ParserUtil.getBeanInfo(IndexedDirectory.class), "groups.members.count");
        assertThrows(IllegalArgumentException.class, () -> DottedPaths.set(directory, path, second, null));
        assertSame(member, changed.members.getFirst());
        assertEquals(first, member.count);
        assertTrue(changed.members.contains(member));
        assertEquals(Map.of(IndexedDirectory.group(1), "group-1", IndexedDirectory.group(2), "group-2"), directory.index);
        assertTrue(DottedPaths.set(directory, path, 3, null));
        assertEquals("group-" + first, directory.index.get(IndexedDirectory.group(3)));
        assertEquals("group-" + second, directory.index.get(IndexedDirectory.group(second)));

        final var input = new Document("groups.members.count", second);
        final var collision = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(input, IndexedDirectory.class));
        assertTrue(collision.getMessage().contains("existing map key"), collision::getMessage);

        final IndexedDirectory updated = MongoDBBase.toEntity(new Document("groups.members.count", 3), IndexedDirectory.class);
        assertEquals("group-" + first, updated.index.get(IndexedDirectory.group(3)));
        assertEquals("group-" + second, updated.index.get(IndexedDirectory.group(second)));
    }

    @Test
    void writableImmutableSetPropertiesCanReplaceTheirCollectionAfterAnUpdate() {
        final Existing directory = MongoDBBase.toEntity(new Document("history.count", 3).append("history.name", "Ada"), Existing.class);
        assertEquals(1, directory.history.size());
        final Detail member = directory.history.iterator().next();
        assertEquals(3, member.count);
        assertEquals("Ada", member.name);
        assertTrue(directory.history.contains(member));
    }

    @Test
    void inheritedListElementsRetainTheirGenericLeafTypes() {
        final Directory directory = MongoDBBase.toEntity(new Document("branches.numbers", List.of(1, 2)).append("prices.amount", 8), Directory.class);

        assertEquals(List.of(1L, 2L), directory.branches.getFirst().numbers);
        assertEquals(8L, directory.prices.getFirst().amount);
    }

    @Test
    void aCollectionParameterDoesNotNecessarilyNameTheElementClass() {
        final Directory directory = MongoDBBase.toEntity(new Document("tagged.count", 4), Directory.class);
        assertEquals(4, directory.tagged.getFirst().count);
    }

    @Test
    void anInheritedImmutableElementIsRejectedBeforeConstruction() {
        final var error = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("frozen.count", 7), Directory.class));

        assertTrue(error.getMessage().contains("frozen.count"), error::getMessage);
        assertTrue(error.getMessage().contains("immutable class"), error::getMessage);
        assertTrue(error.getMessage().contains("Snapshot"), error::getMessage);
    }

    @Test
    void specialCollectionsAreConstructedForBothSiblingFields() {
        final Document row = new Document();
        for (final String name : List.of("collection", "set", "immutable")) {
            row.append(name + ".name", "Ada").append(name + ".count", 2);
        }

        final Directory directory = MongoDBBase.toEntity(row, Directory.class);
        for (final Collection<Detail> values : List.of(directory.collection, directory.set, directory.immutable)) {
            assertEquals(1, values.size());
            final Detail first = values.iterator().next();
            assertEquals("Ada", first.name);
            assertEquals(2, first.count);
            assertTrue(values.contains(first));
        }
    }

    @Test
    void aDirectDottedAliasWinsWhileOtherPathsUseTheCollectionAlias() {
        final Aliases aliases = MongoDBBase.toEntity(new Document("people.name", "summary").append("people.count", 5), Aliases.class);

        assertEquals("summary", aliases.summary);
        assertEquals(5, aliases.members.getFirst().count);
        assertNull(aliases.members.getFirst().name);
    }

    @Data
    public static class Detail {
        private String name;
        private int count;
        private List<Long> numbers;

        @Column(name = "bytes")
        private byte[] payload;
    }

    @Data
    public static class Group {
        private Members members;
    }

    @Data
    public static class Price<T> {
        private T amount;
    }

    public record Snapshot(int count) {
    }

    public static class Members extends LinkedHashSet<Detail> {
    }

    public static class Branches extends ArrayList<Detail> {
    }

    public static class Prices extends ArrayList<Price<Long>> {
    }

    public static class Tagged<T> extends ArrayList<Detail> {
    }

    public static class Frozen extends ArrayList<Snapshot> {
    }

    public static class Existing {
        public Members members = new Members();
        public ImmutableSet<Detail> history = ImmutableSet.of(new Detail());

        public Existing() {
            members.add(new Detail());
        }
    }

    public static class IndexedDirectory {
        private final ConcurrentHashMap<Group, String> index = new ConcurrentHashMap<>();
        public Set<Group> groups = index.keySet("default");

        public IndexedDirectory() {
            index.put(group(1), "group-1");
            index.put(group(2), "group-2");
        }

        static Group group(final int count) {
            final Detail detail = new Detail();
            detail.setCount(count);
            final Group group = new Group();
            group.setMembers(new Members());
            group.members.add(detail);
            return group;
        }
    }

    public static class Aliases {
        @Column(name = "people")
        public Members members;

        @Column(name = "people.name")
        public String summary;
    }

    public static class Directory {
        public Members members;
        public LinkedHashSet<Group> groups;
        public Branches branches;
        public Prices prices;
        public Tagged<Snapshot> tagged;
        public Frozen frozen;
        public SequencedCollection<Detail> collection;
        public SequencedSet<Detail> set;
        public ImmutableCollection<Detail> immutable;
    }
}
