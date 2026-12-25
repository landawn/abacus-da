/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.bson.Document;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.da.DottedPaths;
import com.landawn.abacus.parser.ParserUtil;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableSet;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Unit tests for dotted-key resolution in {@link MongoDBBase#toEntity}, covering plain/copying accessors,
 * builders, collections, sets/queues/reindexing, aliases, generic/parameterized intermediates,
 * deep paths, and immutable/record rejection.
 */
@SuppressWarnings("serial")
class MongoDBBaseDottedPathTest {

    // ---- Plain, copying-accessor, read-only & builder intermediates ----

    @Test
    void dottedKeysThroughPlainAndCopyingAccessorsKeepEveryValue() {
        final PlainPerson plain = MongoDBBase.toEntity(new Document("address.city", "Rome").append("address.zip", 100), PlainPerson.class);
        assertEquals("Rome", plain.getAddress().getCity());
        assertEquals(100L, plain.getAddress().getZip());

        final ObjectId oid = new ObjectId();
        final CopyingPerson person = MongoDBBase.toEntity(new Document("_id", oid).append("address.city", "Paris").append("address.zip", 75001),
                CopyingPerson.class);
        assertEquals(oid.toHexString(), person.getId());
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals(75001L, person.getAddress().getZip());

        final CopyingPerson singleKey = MongoDBBase.toEntity(new Document("address.city", "Paris"), CopyingPerson.class);
        assertEquals("Paris", singleKey.getAddress().getCity());
        assertNull(singleKey.getAddress().getZip());

        final CopyingCompany nested = MongoDBBase.toEntity(new Document("owner.address.city", "Oslo").append("owner.id", "7").append("name", "acme"),
                CopyingCompany.class);
        assertEquals("acme", nested.getName());
        assertEquals("Oslo", nested.getOwner().getAddress().getCity());
        assertEquals("7", nested.getOwner().getId());

        final CopyingCompany embedded = MongoDBBase.toEntity(new Document("owner", new Document("address.city", "Oslo").append("address.zip", 150)),
                CopyingCompany.class);
        assertEquals("Oslo", embedded.getOwner().getAddress().getCity());
        assertEquals(150L, embedded.getOwner().getAddress().getZip());
    }

    @Test
    void dottedKeysThroughCopyingGettersAndCopyingBothAccessorsRetainAllValues() {
        final CopyingGetterPerson single = MongoDBBase.toEntity(new Document("name", "n").append("address.city", "Paris"), CopyingGetterPerson.class);
        assertEquals("n", single.getName());
        assertEquals("Paris", single.getAddress().getCity());

        final CopyingGetterPerson multiple = MongoDBBase.toEntity(new Document("address.city", "Paris").append("address.zip", 75001L),
                CopyingGetterPerson.class);
        assertEquals("Paris", multiple.getAddress().getCity());
        assertEquals(75001L, multiple.getAddress().getZip());

        final CopyingGetterCompany company = MongoDBBase.toEntity(new Document("owner.address.city", "Oslo"), CopyingGetterCompany.class);
        assertEquals("Oslo", company.getOwner().getAddress().getCity());
        final CopyingGetterCompany named = MongoDBBase.toEntity(new Document("owner.name", "o"), CopyingGetterCompany.class);
        assertEquals("o", named.getOwner().getName());

        final CopyingGetterHolder holder = MongoDBBase.toEntity(new Document("name", "x").append("person.address.city", "R"), CopyingGetterHolder.class);
        assertEquals("x", holder.name());
        assertEquals("R", holder.person().getAddress().getCity());

        final CopyingAccessorsPerson one = MongoDBBase.toEntity(new Document("address.city", "Paris"), CopyingAccessorsPerson.class);
        assertEquals("Paris", one.getAddress().getCity());
        final CopyingAccessorsPerson both = MongoDBBase.toEntity(new Document("address.city", "Paris").append("address.zip", 75001L),
                CopyingAccessorsPerson.class);
        assertEquals("Paris", both.getAddress().getCity());
        assertEquals(75001L, both.getAddress().getZip());
    }

    @Test
    void dottedKeyOrderUnresolvablePathsAndReadOnlyIntermediatesAreHandledCorrectly() {
        final CopyingPerson replaced = MongoDBBase.toEntity(new Document("address.city", "Paris").append("address", new Document("zip", 1)),
                CopyingPerson.class);
        assertNull(replaced.getAddress().getCity());
        assertEquals(1L, replaced.getAddress().getZip());

        final PlainPerson merged = MongoDBBase.toEntity(new Document("address", new Document("zip", 1)).append("address.city", "Paris"), PlainPerson.class);
        assertEquals("Paris", merged.getAddress().getCity());
        assertEquals(1L, merged.getAddress().getZip());

        assertNull(MongoDBBase.toEntity(new Document("missing.city", "Rome"), PlainPerson.class).getAddress());
        assertNull(MongoDBBase.toEntity(new Document("address.label", "x"), CopyingPerson.class).getAddress());

        final ReadOnlyAddressOwner owner = MongoDBBase.toEntity(new Document("work.city", "Paris").append("home.city", "Rome").append("name", "n"),
                ReadOnlyAddressOwner.class);
        assertEquals("n", owner.getName());
        assertEquals("Rome", owner.getHome().getCity());
        assertNull(owner.getWork());

        final AddressHolder recordTarget = MongoDBBase.toEntity(new Document("name", "n").append("address.city", "Paris"), AddressHolder.class);
        assertEquals("n", recordTarget.name());
        assertEquals("Paris", recordTarget.address().getCity());
    }

    @Test
    void dottedKeysThroughBuildersAndParameterizedBuildersShareNestedInstances() {
        final BuiltHolder holder = MongoDBBase.toEntity(new Document("name", "n").append("address.city", "Paris").append("address.zip", 75001L),
                BuiltHolder.class);
        assertEquals("n", holder.getName());
        assertEquals("Paris", holder.getAddress().getCity());
        assertEquals(75001L, holder.getAddress().getZip());
        assertNull(MongoDBBase.toEntity(new Document("name", "n"), BuiltHolder.class).getAddress());

        final Document data = new Document("address.city", "old").append("address", new Document("city", "Paris")).append("address.zip", 75001);
        final BuiltHolder updated = MongoDBBase.toEntity(data, BuiltHolder.class);
        assertEquals("Paris", updated.getAddress().getCity());
        assertEquals(75001L, updated.getAddress().getZip());

        data.put("address", null);
        final BuiltHolder cleared = MongoDBBase.toEntity(data, BuiltHolder.class);
        assertNull(cleared.getAddress().getCity());
        assertEquals(75001L, cleared.getAddress().getZip());

        final Document single = new Document("value", new Document("city", "Paris")).append("value.zip", 75001);
        final Document multiple = new Document("value", List.of(new Document("city", "Rome"), new Document("city", "Oslo"))).append("value.zip", 100);
        final Boxes boxes = MongoDBBase.toEntity(new Document("single", single).append("multiple", multiple), Boxes.class);
        assertEquals("Paris", boxes.single().getValue().getCity());
        assertEquals(75001L, boxes.single().getValue().getZip());
        final List<Address> values = boxes.multiple().getValue();
        assertEquals(2, values.size());
        assertEquals("Rome", values.getFirst().getCity());
        assertEquals(100L, values.getFirst().getZip());
        assertEquals("Oslo", values.getLast().getCity());
        assertNull(values.getLast().getZip());
    }

    @Test
    void computedRecordPropertiesAreSkippedAndImmutableIntermediatesAreRejected() {
        final ComputedView expected = new ComputedView("n");
        assertEquals(expected, MongoDBBase.toEntity(new Document("name", "n").append("zip", "invalid"), ComputedView.class));
        assertEquals(expected, MongoDBBase.toEntity(new Document("name", "n").append("address.zip", "invalid"), ComputedView.class));
        assertEquals(expected, MongoDBBase.toEntity(new Document("name", "n").append("address", new Document("zip", "invalid")), ComputedView.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("address.zip", "invalid"), AddressHolder.class));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("point.x", "1"), PointHolder.class));

        assertAll(() -> assertIae("immutable class", () -> MongoDBBase.toEntity(new Document("rec.t", 5), RecHolder.class)),
                () -> assertIae("immutable class", () -> MongoDBBase.toEntity(new Document("rec", new Document("t", 1)).append("rec.t", 5), RecHolder.class)),
                () -> assertEquals(1L, MongoDBBase.toEntity(new Document("rec", new Document("t", 1)), RecHolder.class).getRec().t()));

        assertAll(() -> assertIae("immutable class", () -> MongoDBBase.toEntity(new Document("recs.t", 5), RecListHolder.class)),
                () -> assertIae("immutable class",
                        () -> MongoDBBase.toEntity(new Document("recs", List.of(new Document("t", 1))).append("recs.t", 5), RecListHolder.class)),
                () -> assertEquals(List.of(new Rec(1L)),
                        MongoDBBase.toEntity(new Document("recs", List.of(new Document("t", 1))), RecListHolder.class).getRecs()));
    }

    // ---- Dotted keys through collections, builders, sets & queues ----

    @Test
    void collectionPathsSurviveCopyingAccessorsAndPopulateFirstElement() {
        final PlainBookOwner plain = MongoDBBase.toEntity(new Document("book.addresses.city", "Paris"), PlainBookOwner.class);
        assertEquals(1, plain.getBook().getAddresses().size());
        assertEquals("Paris", plain.getBook().getAddresses().get(0).getCity());

        final List<Address> addresses = MongoDBBase.toEntity(new Document("book.addresses.city", "Paris"), CopyingGetterBookOwner.class)
                .getBook()
                .getAddresses();
        assertEquals(1, addresses == null ? 0 : addresses.size());
        assertEquals("Paris", addresses.get(0).getCity());

        final AddressBook stored = MongoDBBase
                .toEntity(new Document("book.addresses.city", "Paris").append("book.addresses.zip", 75001), CopyingSetterBookOwner.class)
                .getBook();
        assertEquals(1, stored.getAddresses().size());
        assertEquals("Paris", stored.getAddresses().getFirst().getCity());
        assertEquals(75001L, stored.getAddresses().getFirst().getZip());

        final Document existing = new Document("addresses", new ArrayList<>(List.of(new Document("city", "a"), new Document("city", "b"))))
                .append("addresses.zip", 5L);
        final AddressBook first = MongoDBBase.toEntity(existing, AddressBook.class);
        final AddressBook missing = MongoDBBase.toEntity(new Document("addresses.city", "Paris"), AddressBook.class);
        final AddressBook empty = MongoDBBase.toEntity(new Document("addresses", new ArrayList<>()).append("addresses.city", "Rome"), AddressBook.class);
        assertAll(() -> assertEquals(2, first.getAddresses().size()), () -> assertEquals(5L, first.getAddresses().get(0).getZip()),
                () -> assertNull(first.getAddresses().get(1).getZip()), () -> assertEquals("b", first.getAddresses().get(1).getCity()),
                () -> assertEquals(1, missing.getAddresses().size()), () -> assertEquals("Paris", missing.getAddresses().get(0).getCity()),
                () -> assertEquals(1, empty.getAddresses().size()), () -> assertEquals("Rome", empty.getAddresses().get(0).getCity()));

        final Document builderReplace = new Document("addresses.city", "old")
                .append("addresses", List.of(new Document("city", "Paris"), new Document("city", "Oslo")))
                .append("addresses.zip", 75001);
        final List<Address> values = MongoDBBase.toEntity(builderReplace, BuiltBook.class).getAddresses();
        assertEquals(2, values.size());
        assertEquals("Paris", values.getFirst().getCity());
        assertEquals(75001L, values.getFirst().getZip());
        assertEquals("Oslo", values.getLast().getCity());
        assertNull(values.getLast().getZip());

        final BuiltBook book = MongoDBBase.toEntity(new Document("name", "n").append("addresses.city", "Paris").append("addresses.zip", 75001),
                BuiltBook.class);
        assertEquals("n", book.getName());
        assertEquals(1, book.getAddresses().size());
        assertEquals("Paris", book.getAddresses().getFirst().getCity());
        assertEquals(75001L, book.getAddresses().getFirst().getZip());
        assertEquals("Paris",
                MongoDBBase.toEntity(new Document("name", "n").append("addresses", List.of(new Document("city", "Paris"))), BuiltBook.class)
                        .getAddresses()
                        .get(0)
                        .getCity());
    }

    @Test
    void dottedCollectionsPreserveSinglePassScaleOrderAndHashReindexing() {
        final Directory nullValue = MongoDBBase.toEntity(new Document("branches.name", null), Directory.class);
        assertEquals(1, nullValue.branches.size());
        assertNull(nullValue.branches.getFirst().name);

        final class CountedDocument extends Document {
            int visits;

            @Override
            public Set<Map.Entry<String, Object>> entrySet() {
                visits++;
                return super.entrySet();
            }
        }
        final CountedDocument counted = new CountedDocument();
        counted.append("branches.name", "Ada").append("members.name", "Lin");
        final Directory onePass = MongoDBBase.toEntity(counted, Directory.class);
        assertEquals("Ada", onePass.branches.getFirst().name);
        assertEquals("Lin", onePass.members.getFirst().name);
        assertEquals(1, counted.visits);

        final Document siblingValues = new Document("members.name", "Ada").append("members.count", 7).append("members.bytes", new Binary(new byte[] { 3, 4 }));
        final Directory siblingDir = MongoDBBase.toEntity(siblingValues, Directory.class);
        assertEquals(1, siblingDir.members.size());
        final Detail member = siblingDir.members.getFirst();
        assertEquals("Ada", member.name);
        assertEquals(7, member.count);
        assertArrayEquals(new byte[] { 3, 4 }, member.payload);
        assertTrue(siblingDir.members.contains(member));

        final Document scaleFields = new Document("values.amount", "1.00").append("values.samples", List.of("1.00"))
                .append("list.amount", "1.00")
                .append("list.samples", List.of("1.00"))
                .append("existing.amount", "1.00")
                .append("readOnly.amount", "1.00");
        final Measurements scaleRow = MongoDBBase.toEntity(scaleFields, Measurements.class);
        final BigDecimal exact = new BigDecimal("1.00");
        final Measurement value = scaleRow.getValues().iterator().next();
        assertEquals(exact, value.getAmount());
        assertEquals(List.of(exact), value.getSamples());
        assertEquals(Set.of(new Measurement(exact), new Measurement(1d)), scaleRow.getExisting());
        assertEquals(Set.of(new Measurement(exact)), scaleRow.getReadOnly());
        assertEquals(1d, scaleRow.getList().getFirst().getAmount());
        assertEquals(List.of(1d), scaleRow.getList().getFirst().getSamples());

        final Inbox inbox = MongoDBBase.toEntity(new Document("tasks.count", 9), Inbox.class);
        assertEquals(2, inbox.tasks.remove().count);
        assertEquals(9, inbox.tasks.remove().count);
        assertTrue(inbox.tasks.isEmpty());

        final Existing existingSet = MongoDBBase.toEntity(new Document("members.count", 9).append("members.name", "Lin"), Existing.class);
        assertEquals(1, existingSet.members.size());
        final Detail existingMember = existingSet.members.getFirst();
        assertEquals(9, existingMember.count);
        assertEquals("Lin", existingMember.name);
        assertTrue(existingSet.members.contains(existingMember));

        final Directory nestedSets = MongoDBBase.toEntity(new Document("groups.members.count", 3).append("groups.members.name", "Ada"), Directory.class);
        assertEquals(1, nestedSets.groups.size());
        final Group group = nestedSets.groups.getFirst();
        assertEquals(1, group.members.size());
        final Detail nestedMember = group.members.getFirst();
        assertEquals(3, nestedMember.count);
        assertEquals("Ada", nestedMember.name);
        assertTrue(group.members.contains(nestedMember));
        assertTrue(nestedSets.groups.contains(group));

        final Existing immutableSet = MongoDBBase.toEntity(new Document("history.count", 3).append("history.name", "Ada"), Existing.class);
        assertEquals(1, immutableSet.history.size());
        final Detail immutableMember = immutableSet.history.iterator().next();
        assertEquals(3, immutableMember.count);
        assertEquals("Ada", immutableMember.name);
        assertTrue(immutableSet.history.contains(immutableMember));
    }

    @Test
    void inheritedSetUpdateCannotMergeTwoMapKeys() {
        final var directory = new IndexedDirectory();
        final var groups = directory.groups.iterator();
        final var changed = groups.next();
        final var member = changed.members.getFirst();
        final int first = member.count;
        final int second = groups.next().members.getFirst().count;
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
    void inheritedAndSpecialCollectionDottedPathsHandleGenericsImmutablesAndAliases() {
        final Directory genericLeaves = MongoDBBase.toEntity(new Document("branches.numbers", List.of(1, 2)).append("prices.amount", 8), Directory.class);
        assertEquals(List.of(1L, 2L), genericLeaves.branches.getFirst().numbers);
        assertEquals(8L, genericLeaves.prices.getFirst().amount);

        final Directory tagged = MongoDBBase.toEntity(new Document("tagged.count", 4), Directory.class);
        assertEquals(4, tagged.tagged.getFirst().count);

        final var frozenError = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.toEntity(new Document("frozen.count", 7), Directory.class));
        assertTrue(frozenError.getMessage().contains("frozen.count"), frozenError::getMessage);
        assertTrue(frozenError.getMessage().contains("immutable class"), frozenError::getMessage);
        assertTrue(frozenError.getMessage().contains("Snapshot"), frozenError::getMessage);

        final Document specialRow = new Document();
        for (final String name : List.of("collection", "set", "immutable")) {
            specialRow.append(name + ".name", "Ada").append(name + ".count", 2);
        }
        final Directory specialDir = MongoDBBase.toEntity(specialRow, Directory.class);
        for (final Collection<Detail> values : List.of(specialDir.collection, specialDir.set, specialDir.immutable)) {
            assertEquals(1, values.size());
            final Detail first = values.iterator().next();
            assertEquals("Ada", first.name);
            assertEquals(2, first.count);
            assertTrue(values.contains(first));
        }

        final Aliases aliases = MongoDBBase.toEntity(new Document("people.name", "summary").append("people.count", 5), Aliases.class);
        assertEquals("summary", aliases.summary);
        assertEquals(5, aliases.members.getFirst().count);
        assertNull(aliases.members.getFirst().name);

        final Account account = MongoDBBase.toEntity(new Document("customer.orders.name", "new"), Account.class);
        assertEquals(List.of(new Order("new")), account.customer.orders);
        assertNull(account.customer.orderSummary);

        assertUpdatedHistory(MongoDBBase.toEntity(new Document("customer.history.name", "updated"), Account.class).customer);
        assertUpdatedHistory(MongoDBBase.toEntity(new Document("customer.history.name", "updated"), ExistingAccount.class).customer);
    }

    // ---- Dotted keys: binary, array text, generic/parameterized beans & deep paths ----

    @Test
    void dottedKeysConvertBinariesArrayTextAndNarrowedTypeVariables() {
        final BinaryParent parent = MongoDBBase.toEntity(new Document("children.data", new Binary(new byte[] { 1, 2 })), BinaryParent.class);
        assertNotNull(parent.getChildren());
        assertEquals(1, parent.getChildren().size());
        assertArrayEquals(new byte[] { 1, 2 }, parent.getChildren().get(0).getData());

        final NarrowedBoxHolder holder = MongoDBBase.toEntity(new Document("longBox.value", 5).append("optionalBox.value", 5), NarrowedBoxHolder.class);
        assertAll(() -> assertEquals(Long.valueOf(5), holder.getLongBox().getValue()), () -> assertEquals(Optional.of(5L), holder.getOptionalBox().getValue()));

        final String text = "[\"a\", \"b\"]";
        assertAll(
                () -> assertArrayEquals(new String[] { "a", "b" },
                        MongoDBBase.toEntity(new Document("child.tags", text), PlainOuterForTextArray.class).getChild().getTags()),
                () -> assertArrayEquals(new String[] { "a", "b" },
                        MongoDBBase.toEntity(new Document("child.tags", text), TextArrayEntity.class).getChild().getTags()),
                () -> assertEquals("[a]", MongoDBBase.toEntity(new Document("child.label", "[a]"), PlainOuterForTextArray.class).getChild().getLabel()));
    }

    @Test
    void dottedKeysThroughGenericSuperclassesAndParameterizedBeansUseBoundTypeArguments() {
        final DottedOuter dottedKid = MongoDBBase.toEntity(new Document("kid.items", 5), DottedOuter.class);
        final DottedOuter nestedKid = MongoDBBase.toEntity(new Document("kid", new Document("items", 5)), DottedOuter.class);
        final DottedOuter dottedTyped = MongoDBBase.toEntity(new Document("typed.items", 5), DottedOuter.class);
        final DottedOuter nestedTyped = MongoDBBase.toEntity(new Document("typed", new Document("items", 5)), DottedOuter.class);
        final DottedOuter dottedLists = MongoDBBase.toEntity(new Document("lists.items", 5), DottedOuter.class);
        final DottedOuter nestedLists = MongoDBBase.toEntity(new Document("lists", new Document("items", 5)), DottedOuter.class);
        final DottedOuter dottedMaybe = MongoDBBase.toEntity(new Document("maybe.items", 5), DottedOuter.class);
        final DottedOuter nestedMaybe = MongoDBBase.toEntity(new Document("maybe", new Document("items", 5)), DottedOuter.class);
        final DottedOuter dottedListKid = MongoDBBase.toEntity(new Document("listKid.items", 5), DottedOuter.class);
        final DottedOuter nestedListKid = MongoDBBase.toEntity(new Document("listKid", new Document("items", 5)), DottedOuter.class);

        assertAll(() -> assertInstanceOf(LongList.class, dottedKid.getKid().getItems()),
                () -> assertEquals(List.of(Long.class), elementClasses(dottedKid.getKid().getItems())),
                () -> assertEquals(nestedKid.getKid().getItems(), dottedKid.getKid().getItems()),
                () -> assertEquals(List.of(Long.class), elementClasses(dottedTyped.getTyped().getItems())),
                () -> assertEquals(nestedTyped.getTyped().getItems(), dottedTyped.getTyped().getItems()),
                () -> assertEquals(List.of(Long.class), elementClasses(dottedLists.getLists().getItems().get(0))),
                () -> assertEquals(nestedLists.getLists().getItems(), dottedLists.getLists().getItems()),
                () -> assertEquals(List.of(Long.class), elementClasses(dottedMaybe.getMaybe().getItems().get())),
                () -> assertEquals(nestedMaybe.getMaybe().getItems(), dottedMaybe.getMaybe().getItems()),
                () -> assertInstanceOf(LongList.class, dottedListKid.getListKid().getItems().get(0)),
                () -> assertEquals(List.of(Long.class), elementClasses(dottedListKid.getListKid().getItems().get(0))),
                () -> assertEquals(nestedListKid.getListKid().getItems(), dottedListKid.getListKid().getItems()),
                () -> assertThrows(NumberFormatException.class, () -> MongoDBBase.toEntity(new Document("kid.items", "x"), DottedOuter.class)));

        final NodeHolder inner = MongoDBBase.toEntity(new Document("node", new Document("value", 5).append("next.value", 6)), NodeHolder.class);
        final NodeHolder nested = MongoDBBase.toEntity(new Document("node", new Document("value", 5).append("next", new Document("value", 6))),
                NodeHolder.class);
        final NodeHolder outer = MongoDBBase.toEntity(new Document("node.value", 5).append("node.next.value", 6), NodeHolder.class);
        final GenHolderHolder innerBox = MongoDBBase.toEntity(new Document("g", new Document("own", 5).append("box.value", 6).append("box.items", 7)),
                GenHolderHolder.class);
        final GenHolderHolder nestedBox = MongoDBBase
                .toEntity(new Document("g", new Document("own", 5).append("box", new Document("value", 6).append("items", 7))), GenHolderHolder.class);

        assertAll(() -> assertEquals(Long.class, inner.getNode().getNext().getValue().getClass()),
                () -> assertEquals(Long.class, nested.getNode().getNext().getValue().getClass()),
                () -> assertEquals(Long.class, outer.getNode().getNext().getValue().getClass()),
                () -> assertEquals(6L, (Object) inner.getNode().getNext().getValue()), () -> assertEquals(5L, (Object) inner.getNode().getValue()),
                () -> assertEquals(Long.class, innerBox.getG().getBox().getValue().getClass()),
                () -> assertEquals(List.of(Long.class), elementClasses(innerBox.getG().getBox().getItems())),
                () -> assertEquals(nestedBox.getG().getBox().getItems(), innerBox.getG().getBox().getItems()),
                () -> assertEquals((Object) nestedBox.getG().getBox().getValue(), (Object) innerBox.getG().getBox().getValue()),
                () -> assertEquals(Long.class, innerBox.getG().getOwn().getClass()));

        for (final Object stored : new Object[] { 7, "7", 1.5d, new Date(1000), "abc", "" }) {
            final String outerOutcome = outcome(new Document("ibox.value.id", stored));
            assertAll(String.valueOf(stored), () -> assertEquals(outerOutcome, outcome(new Document("ibox", new Document("value.id", stored)))),
                    () -> assertEquals(outerOutcome, outcome(new Document("ibox", new Document("value", new Document("id", stored))))),
                    () -> assertEquals(outcome(new Document("ibox.value.nums", stored)), outcome(new Document("ibox", new Document("value.nums", stored)))));
        }
        assertAll(() -> assertEquals("id=7 nums=null", outcome(new Document("ibox", new Document("value.id", 7)))),
                () -> assertEquals("id=7 nums=[1]", outcome(new Document("ibox", new Document("value.id", 7).append("value.nums", List.of(1))))),
                () -> assertEquals("id=7 nums=[1]",
                        outcome(new Document("ibox", new Document("value", new Document("nums", List.of(1))).append("value.id", 7)))));
    }

    @Test
    void dottedPathDeeperThan64SegmentsSetsOnlyCopiedIntermediateAgain() {
        final int depth = Chain.LENGTH;
        final String key = String.join(".", Collections.nCopies(depth, "next")) + ".value";

        final Chain root = MongoDBBase.toEntity(new Document(key, "v"), Chain.class);

        final Chain[] nodes = new Chain[depth + 1];
        nodes[0] = root;
        for (int i = 1; i <= depth; i++) {
            nodes[i] = nodes[i - 1].next;
            assertNotNull(nodes[i], "depth " + i);
        }

        assertAll(() -> assertEquals("v", nodes[depth].value), () -> assertEquals(1, nodes[1].nextSets, "depth 1 set once"),
                () -> assertEquals(2, nodes[Chain.COPY_DEPTH].nextSets, "copied intermediate set again"));
    }

    @Test
    void dottedPathSkipsJsonCodecIntermediateHandlesNullReadOnlyAndFormattedBlankAndAbstractIntermediate() {
        // Intermediate whose jsonXmlType is JSONType (not a bean) is skipped by nestedPropertyPath (L3233-3234)
        final JsonFieldOwner jsonOwner = MongoDBBase.toEntity(new Document("address.city", "Rome"), JsonFieldOwner.class);
        assertNull(jsonOwner.getAddress());

        // Read-only intermediate with explicit null dotted value (L3188: readOnly && value == null)
        final ReadOnlyAddressOwner readOnlyNull = MongoDBBase.toEntity(new Document("home.city", null), ReadOnlyAddressOwner.class);
        assertNull(readOnlyNull.getHome().getCity());

        // Abstract intermediate without builder (L3175)
        final AbstractHolder abstractHolder = MongoDBBase.toEntity(new Document("child.city", "Paris"), AbstractHolder.class);
        assertNotNull(abstractHolder.getChild());

        // Stored JSON with formatted dotted leaf that decodes to null (L3212)
        final FormattedDottedRoot formattedRoot = MongoDBBase.toEntity(new Document("holder", "{\"leaf.day\":\"\"}"), FormattedDottedRoot.class);
        assertNotNull(formattedRoot.getHolder());
        assertNull(formattedRoot.getHolder().getLeaf().getDay());
    }

    // ---- Helpers & Fixtures ----

    private static void assertUpdatedHistory(final Customer customer) {
        final Set<Order> history = customer.history;
        assertEquals(2, history.size());
        assertTrue(history.contains(new Order("updated")));
        assertTrue(history.contains(new Order("untouched")));
        assertNull(customer.historySummary);
    }

    private static List<Class<?>> elementClasses(final Iterable<?> values) {
        final List<Class<?>> classes = new ArrayList<>();
        for (final Object value : values) {
            classes.add(value == null ? null : value.getClass());
        }
        return classes;
    }

    private static IllegalArgumentException assertIae(final String expectedPart, final Executable executable) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, executable);
        assertTrue(e.getMessage().contains(expectedPart), e.getMessage());
        return e;
    }

    private static String outcome(final Document doc) {
        try {
            final GenericBox<?> box = MongoDBBase.toEntity(doc, InnerBoxHolder.class).getIbox();
            final Object value = box == null ? null : box.getValue();
            return value == null ? "no value" : "id=" + ((IdBean) value).getId() + " nums=" + ((IdBean) value).getNums();
        } catch (final RuntimeException e) {
            return e.getClass().getName();
        }
    }

    public static class Address {
        private String city;
        private Long zip;

        public Address() {
        }

        public Address(final Address other) {
            city = other.city;
            zip = other.zip;
        }

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }

        public Long getZip() {
            return zip;
        }

        public void setZip(final Long zip) {
            this.zip = zip;
        }

        public String getLabel() {
            return city + "-" + zip;
        }
    }

    @AccessFieldByMethod
    public static class CopyingPerson {
        private String id;
        private Address address;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Address getAddress() {
            return address;
        }

        public void setAddress(final Address address) {
            this.address = address == null ? null : new Address(address);
        }
    }

    @AccessFieldByMethod
    public static class CopyingCompany {
        private String name;
        private CopyingPerson owner;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public CopyingPerson getOwner() {
            return owner;
        }

        public void setOwner(final CopyingPerson owner) {
            if (owner == null) {
                this.owner = null;
            } else {
                this.owner = new CopyingPerson();
                this.owner.setId(owner.getId());
                this.owner.setAddress(owner.getAddress());
            }
        }
    }

    public static class PlainPerson {
        private Address address;

        public Address getAddress() {
            return address;
        }

        public void setAddress(final Address address) {
            this.address = address;
        }
    }

    public record AddressHolder(String name, Address address) {
    }

    public static final class BuiltHolder {
        private final String name;
        private final Address address;

        BuiltHolder(final String name, final Address address) {
            this.name = name;
            this.address = address;
        }

        public String getName() {
            return name;
        }

        public Address getAddress() {
            return address;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String name;
            private Address address;

            public Builder name(final String name) {
                this.name = name;
                return this;
            }

            public Builder address(final Address address) {
                this.address = address;
                return this;
            }

            public BuiltHolder build() {
                return new BuiltHolder(name, address);
            }
        }
    }

    public static final class BuiltBox<T> {
        private final T value;

        private BuiltBox(final T value) {
            this.value = value;
        }

        public T getValue() {
            return value;
        }

        public static <T> Builder<T> builder() {
            return new Builder<>();
        }

        public static final class Builder<T> {
            private T value;

            public Builder<T> value(final T value) {
                this.value = value;
                return this;
            }

            public BuiltBox<T> build() {
                return new BuiltBox<>(value);
            }
        }
    }

    public record Boxes(BuiltBox<Address> single, BuiltBox<List<Address>> multiple) {
    }

    @AccessFieldByMethod
    public static class CopyingGetterPerson {
        private String name;
        private Address address;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Address getAddress() {
            return address == null ? null : new Address(address);
        }

        public void setAddress(final Address address) {
            this.address = address;
        }
    }

    @AccessFieldByMethod
    public static class CopyingGetterCompany {
        private CopyingGetterPerson owner;

        public CopyingGetterPerson getOwner() {
            if (owner == null) {
                return null;
            }
            final CopyingGetterPerson copy = new CopyingGetterPerson();
            copy.setName(owner.name);
            copy.setAddress(owner.address);
            return copy;
        }

        public void setOwner(final CopyingGetterPerson owner) {
            this.owner = owner;
        }
    }

    @AccessFieldByMethod
    public static class CopyingAccessorsPerson {
        private Address address;

        public Address getAddress() {
            return address == null ? null : new Address(address);
        }

        public void setAddress(final Address address) {
            this.address = address == null ? null : new Address(address);
        }
    }

    public record CopyingGetterHolder(String name, CopyingGetterPerson person) {
    }

    public record Point(String x, String y) {
    }

    public static class PointHolder {
        private Point point;

        public Point getPoint() {
            return point;
        }

        public void setPoint(final Point point) {
            this.point = point;
        }
    }

    public static class AddressBook {
        private List<Address> addresses;

        public List<Address> getAddresses() {
            return addresses;
        }

        public void setAddresses(final List<Address> addresses) {
            this.addresses = addresses;
        }
    }

    public static class PlainBookOwner {
        private AddressBook book;

        public AddressBook getBook() {
            return book;
        }

        public void setBook(final AddressBook book) {
            this.book = book;
        }
    }

    @AccessFieldByMethod
    public static class CopyingGetterBookOwner {
        private AddressBook book;

        public AddressBook getBook() {
            if (book == null) {
                return null;
            }
            final AddressBook copy = new AddressBook();
            copy.setAddresses(book.getAddresses());
            return copy;
        }

        public void setBook(final AddressBook book) {
            this.book = book;
        }
    }

    @AccessFieldByMethod
    public static class CopyingSetterBookOwner {
        private AddressBook book;

        public AddressBook getBook() {
            return book;
        }

        public void setBook(final AddressBook value) {
            book = new AddressBook();
            book.setAddresses(value.getAddresses());
        }
    }

    public static final class BuiltBook {
        private final String name;
        private final List<Address> addresses;

        BuiltBook(final String name, final List<Address> addresses) {
            this.name = name;
            this.addresses = addresses;
        }

        public String getName() {
            return name;
        }

        public List<Address> getAddresses() {
            return addresses;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String name;
            private List<Address> addresses;

            public Builder name(final String name) {
                this.name = name;
                return this;
            }

            public Builder addresses(final List<Address> addresses) {
                this.addresses = addresses;
                return this;
            }

            public BuiltBook build() {
                return new BuiltBook(name, addresses);
            }
        }
    }

    public record ComputedView(String name) {
        public long getZip() {
            return 1;
        }

        public Address getAddress() {
            return new Address();
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnlyAddressOwner {
        private String name;
        private final Address home = new Address();

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Address getHome() {
            return home;
        }

        public Address getWork() {
            return null;
        }
    }

    public record Rec(Long t) {
    }

    public static class RecHolder {
        private Rec rec;

        public Rec getRec() {
            return rec;
        }

        public void setRec(final Rec rec) {
            this.rec = rec;
        }
    }

    public static class RecListHolder {
        private List<Rec> recs;

        public List<Rec> getRecs() {
            return recs;
        }

        public void setRecs(final List<Rec> recs) {
            this.recs = recs;
        }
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

    @Data
    public static class Account {
        private Customer customer;
    }

    @Data
    public static class ExistingAccount {
        private Customer customer = new Customer();
    }

    @Data
    public static class Customer {
        private List<Order> orders;
        private Set<Order> history = new LinkedHashSet<>(List.of(new Order("old"), new Order("untouched")));

        @Column(name = "orders.name")
        private String orderSummary;

        @Column(name = "history.name")
        private String historySummary;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Order {
        private String name;
    }

    public static class BinaryChild {
        private byte[] data;

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }
    }

    public static class BinaryParent {
        private List<BinaryChild> children;

        public List<BinaryChild> getChildren() {
            return children;
        }

        public void setChildren(final List<BinaryChild> children) {
            this.children = children;
        }
    }

    public static class GenericBox<T> {
        private List<T> items;
        private T value;

        public List<T> getItems() {
            return items;
        }

        public void setItems(final List<T> items) {
            this.items = items;
        }

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class LongBox extends GenericBox<Long> {
    }

    public static class OptionalLongBox extends GenericBox<Optional<Long>> {
    }

    public static class NarrowedBoxHolder {
        private LongBox longBox;
        private OptionalLongBox optionalBox;

        public LongBox getLongBox() {
            return longBox;
        }

        public void setLongBox(final LongBox longBox) {
            this.longBox = longBox;
        }

        public OptionalLongBox getOptionalBox() {
            return optionalBox;
        }

        public void setOptionalBox(final OptionalLongBox optionalBox) {
            this.optionalBox = optionalBox;
        }
    }

    public static class TextArrayEntity {
        private String label;
        private String[] tags;
        private TextArrayEntity child;

        public String getLabel() {
            return label;
        }

        public void setLabel(final String label) {
            this.label = label;
        }

        public String[] getTags() {
            return tags;
        }

        public void setTags(final String[] tags) {
            this.tags = tags;
        }

        public TextArrayEntity getChild() {
            return child;
        }

        public void setChild(final TextArrayEntity child) {
            this.child = child;
        }
    }

    public static class PlainOuterForTextArray {
        private String name;
        private TextArrayEntity child;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public TextArrayEntity getChild() {
            return child;
        }

        public void setChild(final TextArrayEntity child) {
            this.child = child;
        }
    }

    public static class LongList extends ArrayList<Long> {
    }

    public static class Parent<T> {
        private T items;

        public T getItems() {
            return items;
        }

        public void setItems(final T items) {
            this.items = items;
        }
    }

    public static class ListParent<T> {
        private List<T> items;

        public List<T> getItems() {
            return items;
        }

        public void setItems(final List<T> items) {
            this.items = items;
        }
    }

    public static class Child extends Parent<LongList> {
    }

    public static class ListChild extends ListParent<LongList> {
    }

    public static class DottedOuter {
        private Child kid;
        private Parent<LongList> typed;
        private Parent<List<LongList>> lists;
        private Parent<Optional<LongList>> maybe;
        private ListChild listKid;

        public Child getKid() {
            return kid;
        }

        public void setKid(final Child kid) {
            this.kid = kid;
        }

        public Parent<LongList> getTyped() {
            return typed;
        }

        public void setTyped(final Parent<LongList> typed) {
            this.typed = typed;
        }

        public Parent<List<LongList>> getLists() {
            return lists;
        }

        public void setLists(final Parent<List<LongList>> lists) {
            this.lists = lists;
        }

        public Parent<Optional<LongList>> getMaybe() {
            return maybe;
        }

        public void setMaybe(final Parent<Optional<LongList>> maybe) {
            this.maybe = maybe;
        }

        public ListChild getListKid() {
            return listKid;
        }

        public void setListKid(final ListChild listKid) {
            this.listKid = listKid;
        }
    }

    public static class Node<T> {
        private T value;
        private Node<T> next;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }

        public Node<T> getNext() {
            return next;
        }

        public void setNext(final Node<T> next) {
            this.next = next;
        }
    }

    public static class NodeHolder {
        private Node<Long> node;

        public Node<Long> getNode() {
            return node;
        }

        public void setNode(final Node<Long> node) {
            this.node = node;
        }
    }

    public static class GenHolder<T> {
        private GenericBox<T> box;
        private T own;

        public GenericBox<T> getBox() {
            return box;
        }

        public void setBox(final GenericBox<T> box) {
            this.box = box;
        }

        public T getOwn() {
            return own;
        }

        public void setOwn(final T own) {
            this.own = own;
        }
    }

    public static class GenHolderHolder {
        private GenHolder<Long> g;

        public GenHolder<Long> getG() {
            return g;
        }

        public void setG(final GenHolder<Long> g) {
            this.g = g;
        }
    }

    public static class IdBean {
        private Long id;
        private List<Long> nums;

        public Long getId() {
            return id;
        }

        public void setId(final Long id) {
            this.id = id;
        }

        public List<Long> getNums() {
            return nums;
        }

        public void setNums(final List<Long> nums) {
            this.nums = nums;
        }
    }

    public static class InnerBoxHolder {
        private GenericBox<IdBean> ibox;

        public GenericBox<IdBean> getIbox() {
            return ibox;
        }

        public void setIbox(final GenericBox<IdBean> ibox) {
            this.ibox = ibox;
        }
    }

    @AccessFieldByMethod
    public static class Chain {
        static final int LENGTH = 70;
        static final int COPY_DEPTH = 65;

        private int depth;
        private Chain next;
        private String value;
        int nextSets;

        public Chain() {
            Chain node = this;
            for (int i = 1; i <= LENGTH; i++) {
                node.setNext(new Chain(i));
                node = node.next;
            }
        }

        private Chain(final int depth) {
            this.depth = depth;
        }

        public Chain getNext() {
            if (depth == COPY_DEPTH && next != null) {
                final Chain copy = new Chain(next.depth);
                copy.next = next.next;
                copy.value = next.value;
                return copy;
            }
            return next;
        }

        public void setNext(final Chain next) {
            nextSets++;
            if (next != null) {
                next.depth = depth + 1;
            }
            this.next = next;
        }

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public static class JsonFieldOwner {
        @JsonXmlField(type = "JSON<com.landawn.abacus.da.mongodb.MongoDBBaseDottedPathTest$Address>")
        private Address address;

        public Address getAddress() {
            return address;
        }

        public void setAddress(final Address address) {
            this.address = address;
        }
    }

    public static class ReadOnlyNullAddressOwner {
        private final Address address = new Address();
        private String tag;

        {
            address.setCity("initial");
        }

        public Address getAddress() {
            return address;
        }

        public String getTag() {
            return tag;
        }

        public void setTag(final String tag) {
            this.tag = tag;
        }
    }

    public abstract static class AbstractAddress {
        private String city;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }
    }

    public static class ConcreteAddress extends AbstractAddress {
    }

    public static class AbstractHolder {
        private final AbstractAddress child = new ConcreteAddress();
        private String tag;

        public AbstractAddress getChild() {
            return child;
        }

        public String getTag() {
            return tag;
        }

        public void setTag(final String tag) {
            this.tag = tag;
        }
    }

    public static class FormattedLeaf {
        @JsonXmlField(dateFormat = "yyyyMMdd")
        private java.time.LocalDate day;

        public java.time.LocalDate getDay() {
            return day;
        }

        public void setDay(final java.time.LocalDate day) {
            this.day = day;
        }
    }

    public static class FormattedDottedHolder {
        private FormattedLeaf leaf;

        public FormattedLeaf getLeaf() {
            return leaf;
        }

        public void setLeaf(final FormattedLeaf leaf) {
            this.leaf = leaf;
        }
    }

    public static class FormattedDottedRoot {
        private FormattedDottedHolder holder;

        public FormattedDottedHolder getHolder() {
            return holder;
        }

        public void setHolder(final FormattedDottedHolder holder) {
            this.holder = holder;
        }
    }
}
