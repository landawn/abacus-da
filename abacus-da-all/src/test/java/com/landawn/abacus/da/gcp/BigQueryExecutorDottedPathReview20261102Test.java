package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedSet;

/**
 * Regression tests for the 2026-11-02 review of {@link BigQueryExecutor}: dotted column names whose property path passes
 * through a property whose setter stores a copy of its argument.
 */
public class BigQueryExecutorDottedPathReview20261102Test {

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

    /** PropInfo writes an {@code @AccessFieldByMethod} bean through its setters, and this setter stores a copy. */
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
        private CopyingPerson owner;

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

    /** The opposite of {@link CopyingPerson}: a plain setter, but a getter that returns a new copy on every read. */
    @AccessFieldByMethod
    public static class CopyingGetterPerson {
        private Address address;

        public Address getAddress() {
            return address == null ? null : new Address(address);
        }

        public void setAddress(final Address address) {
            this.address = address;
        }

        Address storedAddress() {
            return address;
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
            copy.setAddress(owner.storedAddress());
            return copy;
        }

        public void setOwner(final CopyingGetterPerson owner) {
            this.owner = owner;
        }

        CopyingGetterPerson storedOwner() {
            return owner;
        }
    }

    public record RecordPerson(String id, Address address) {
    }

    /** An immutable bean created through its builder: the row is filled into the builder, which has no getters. */
    public static final class BuiltPerson {
        private final String id;
        private final Address address;
        private final List<Address> addresses;
        private final AddressBook book;

        BuiltPerson(final Builder builder) {
            id = builder.id;
            address = builder.address;
            addresses = builder.addresses;
            book = builder.book;
        }

        public String getId() {
            return id;
        }

        public Address getAddress() {
            return address;
        }

        public List<Address> getAddresses() {
            return addresses;
        }

        public AddressBook getBook() {
            return book;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private String id;
            private Address address;
            private List<Address> addresses;
            private AddressBook book;

            public Builder id(final String id) {
                this.id = id;
                return this;
            }

            public Builder address(final Address address) {
                this.address = address;
                return this;
            }

            public Builder addresses(final List<Address> addresses) {
                this.addresses = addresses.stream().map(Address::new).toList();
                return this;
            }

            public Builder book(final AddressBook book) {
                this.book = copyBook(book);
                return this;
            }

            public BuiltPerson build() {
                return new BuiltPerson(this);
            }
        }
    }

    @Test
    public void completeStructsAndRepeatedStructsSupplySubsequentDottedBuilderColumns() {
        final FieldList city = FieldList.of(Field.of("city", StandardSQLTypeName.STRING));
        final FieldList fields = FieldList.of(Field.of("address.city", StandardSQLTypeName.STRING),
                Field.newBuilder("address", StandardSQLTypeName.STRUCT, city).build(), Field.of("address.zip", StandardSQLTypeName.INT64),
                Field.newBuilder("addresses", StandardSQLTypeName.STRUCT, city).setMode(Field.Mode.REPEATED).build(),
                Field.of("addresses.zip", StandardSQLTypeName.INT64));
        final FieldValue paris = FieldValue.of(FieldValue.Attribute.RECORD,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Paris")), city));
        final FieldValue oslo = FieldValue.of(FieldValue.Attribute.RECORD,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "Oslo")), city));
        final FieldValueList row = FieldValueList
                .of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "old"), paris, FieldValue.of(FieldValue.Attribute.PRIMITIVE, "75001"),
                        FieldValue.of(FieldValue.Attribute.REPEATED, List.of(oslo, paris)), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "100")), fields);

        final BuiltPerson person = BigQueryExecutor.toEntity(fields, row, BuiltPerson.class);
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals(75001L, person.getAddress().getZip());
        // The builder snapshots its list on every assignment, so a changed child must be published again.
        assertEquals(2, person.getAddresses().size());
        assertEquals("Oslo", person.getAddresses().getFirst().getCity());
        assertEquals(100L, person.getAddresses().getFirst().getZip());
        assertEquals("Paris", person.getAddresses().getLast().getCity());
        assertNull(person.getAddresses().getLast().getZip());
    }

    @Test
    public void nullStructReplacementDoesNotResurrectEarlierDottedBuilderColumns() {
        final BuiltPerson person = read(BuiltPerson.class, "address.city", "old", "address", null, "address.zip", 100L);
        assertNull(person.getAddress().getCity());
        assertEquals(100L, person.getAddress().getZip());
    }

    @Test
    public void testDottedColumns_BuilderTarget_WriteIntoOneNestedBean() {
        // Before this fix (and in earlier versions): ClassCastException "Cannot cast BuiltPerson$Builder to BuiltPerson", from the bean's
        // getter invoked on the builder.
        final BuiltPerson person = read(BuiltPerson.class, "id", "1", "address.city", "Paris", "address.zip", 75001L);

        assertEquals("1", person.getId());
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals(75001L, person.getAddress().getZip());

        assertEquals("1", read(BuiltPerson.class, "id", "1").getId());
        assertNull(read(BuiltPerson.class, "id", "1").getAddress());
    }

    private static <T> T read(final Class<T> targetClass, final Object... namesAndValues) {
        final List<Field> fields = new ArrayList<>();
        final List<FieldValue> cells = new ArrayList<>();

        for (int i = 0; i < namesAndValues.length; i += 2) {
            final Object value = namesAndValues[i + 1];
            fields.add(Field.of((String) namesAndValues[i], value instanceof Long ? StandardSQLTypeName.INT64 : StandardSQLTypeName.STRING));
            cells.add(FieldValue.of(FieldValue.Attribute.PRIMITIVE, value == null ? null : value.toString()));
        }

        final Schema schema = Schema.of(fields);

        return BigQueryExecutor.toEntity(schema, FieldValueList.of(cells, schema.getFields()), targetClass);
    }

    @Test
    public void testDottedColumns_CopyingSetter_KeepsEveryValue() {
        final CopyingPerson person = read(CopyingPerson.class, "id", "1", "address.city", "Paris", "address.zip", 75001L);

        assertEquals("1", person.getId());
        // Before the fix: the path setter wrote "Paris" into the Address it created, not into the copy the setter stored.
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals(75001L, person.getAddress().getZip());
    }

    @Test
    public void testDottedColumn_CopyingSetter_SingleColumn() {
        final CopyingPerson person = read(CopyingPerson.class, "address.city", "Paris");

        assertEquals("Paris", person.getAddress().getCity());
        assertNull(person.getAddress().getZip());
    }

    @Test
    public void testDottedColumns_CopyingSetters_NestedTwoLevels() {
        final CopyingCompany company = read(CopyingCompany.class, "owner.address.city", "Oslo", "owner.id", "7");

        assertEquals("Oslo", company.getOwner().getAddress().getCity());
        assertEquals("7", company.getOwner().getId());
    }

    @Test
    public void testDottedColumns_PlainSetter_AssignsIntoOneInstance() {
        final PlainPerson person = read(PlainPerson.class, "address.city", "Rome", "address.zip", 100L);

        assertEquals("Rome", person.getAddress().getCity());
        assertEquals(100L, person.getAddress().getZip());
    }

    @Test
    public void testDottedColumn_UnresolvablePathIsIgnored() {
        final PlainPerson person = read(PlainPerson.class, "missing.city", "Rome");

        assertNull(person.getAddress());
    }

    @Test
    public void testDottedColumn_ReadOnlyLeafCreatesNoIntermediate() {
        final CopyingPerson person = read(CopyingPerson.class, "address.label", "x");

        assertNull(person.getAddress());
    }

    @Test
    public void testDottedColumns_CopyingGetter_KeepsValueOfCreatedBean() {
        final CopyingGetterPerson person = read(CopyingGetterPerson.class, "address.city", "Paris", "address.zip", 75001L);

        // The value written while the bean is created is kept, as by the dependency's path setter. A later column reaches only
        // the getter's copy: the earlier code (and the previous fix) wrote into that detached copy and lost 75001; the copy is now set on
        // the owner again after the write.
        assertEquals("Paris", person.storedAddress().getCity());
        assertEquals(75001L, person.storedAddress().getZip());
    }

    /** Both accessors copy: no instance the path could write into is reachable; only the setter can store the value. */
    @AccessFieldByMethod
    public static class CopyingAccessorsPerson {
        private Address address;

        public Address getAddress() {
            return address == null ? null : new Address(address);
        }

        public void setAddress(final Address address) {
            this.address = address == null ? null : new Address(address);
        }

        Address storedAddress() {
            return address;
        }
    }

    @Test
    public void testDottedColumns_CopyingAccessors_KeepEveryValue() {
        // The earlier code (and the previous fix) wrote into a detached instance and kept an empty intermediate; the written instance is now
        // set again, and the setter stores a copy holding the value.
        final CopyingAccessorsPerson person = read(CopyingAccessorsPerson.class, "address.city", "Paris", "address.zip", 75001L);

        assertEquals("Paris", person.storedAddress().getCity());
        assertEquals(75001L, person.storedAddress().getZip());
    }

    @Test
    public void testDottedColumn_CopyingGetters_NestedTwoLevels() {
        final CopyingGetterCompany company = read(CopyingGetterCompany.class, "owner.address.city", "Oslo");

        assertEquals("Oslo", company.storedOwner().storedAddress().getCity());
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

    /** The getter returns a copy that shares the stored book's address list; the setter stores its argument. */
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

    private static AddressBook copyBook(final AddressBook book) {
        final AddressBook copy = new AddressBook();
        if (book.getAddresses() != null) {
            copy.setAddresses(book.getAddresses().stream().map(Address::new).toList());
        }

        return copy;
    }

    @AccessFieldByMethod
    public static class CopyingBookOwner {
        private AddressBook book;

        public AddressBook getBook() {
            return book == null ? null : copyBook(book);
        }

        public void setBook(final AddressBook book) {
            this.book = copyBook(book);
        }
    }

    @Entity
    @AccessFieldByMethod
    public static class ReadOnlyOwner {
        private final AddressBook present = new AddressBook();
        private String id;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public AddressBook getPresent() {
            return present;
        }

        public AddressBook getMissing() {
            return null;
        }
    }

    @Test
    public void collectionPathWritesBackThroughCopyingAccessors() {
        final CopyingBookOwner owner = read(CopyingBookOwner.class, "book.addresses.city", "Paris", "book.addresses.zip", 75001L);
        assertAddress(owner.getBook().getAddresses(), "Paris", 75001L);
    }

    @Entity
    public static class SortedBook {
        public Set<Address> addresses = new TreeSet<>(Comparator.comparing(Address::getCity));

        public SortedBook() {
            for (final String city : List.of("London", "Paris")) {
                final Address address = new Address();
                address.setCity(city);
                addresses.add(address);
            }
        }
    }

    @Test
    void rewritingTheFirstAddressInASortedSetRestoresItsOrdering() {
        final SortedBook book = read(SortedBook.class, "addresses.city", "Rome");
        assertEquals(List.of("Paris", "Rome"), book.addresses.stream().map(Address::getCity).toList());
    }

    // T describes an unrelated type. Its zip property must not determine the type used to read addresses.zip.
    public static class Addresses<T> extends ArrayList<Address> {
        private static final long serialVersionUID = 1L;
    }

    public record TextAddress(String zip) {
    }

    public static class Cities extends TreeSet<Address> {
        private static final long serialVersionUID = 1L;

        public Cities() {
            super(Comparator.comparing(Address::getCity));
        }
    }

    @Entity
    public static class InheritedBook {
        public Addresses<TextAddress> addresses;
        public Cities cities = new Cities();
        public ImmutableCollection<Address> archived = ImmutableCollection.wrap(List.of());

        public InheritedBook() {
            cities.addAll(new SortedBook().addresses);
        }
    }

    @Test
    void dottedColumnsUseTheInheritedElementForNewAndExistingCollections() {
        final InheritedBook book = read(InheritedBook.class, "addresses.zip", 75001L, "cities.city", "Rome", "addresses.city", "Paris");
        assertAddress(book.addresses, "Paris", 75001L);
        assertEquals(List.of("Paris", "Rome"), book.cities.stream().map(Address::getCity).toList());
    }

    public record AddressGroups(SequencedCollection<Address> all, SequencedSet<Address> unique, ImmutableCollection<Address> snapshot) {
    }

    @Test
    void dottedColumnsReplaceAnEmptyImmutableCollectionWhenWritable() {
        final InheritedBook book = read(InheritedBook.class, "archived.city", "Paris", "archived.zip", 75001L);
        assertAddress(List.copyOf(book.archived), "Paris", 75001L);
    }

    @Entity
    public static class Region {
        public String name;

        @Override
        public int hashCode() {
            return Objects.hashCode(name);
        }

        @Override
        public boolean equals(final Object other) {
            return other instanceof Region region && Objects.equals(name, region.name);
        }
    }

    @Entity
    public static class ImmutableBook {
        public ImmutableSet<Region> regions;
        public ImmutableSortedSet<Address> cities = ImmutableSortedSet.wrap(new TreeSet<Address>(Comparator.comparing(Address::getCity)));

        public ImmutableBook() {
            final Set<Region> ordered = new LinkedHashSet<>();
            for (final String name : List.of("North", "East", "South")) {
                final Region region = new Region();
                region.name = name;
                ordered.add(region);
            }
            regions = ImmutableSet.wrap(ordered);
        }
    }

    @Test
    void immutableSetUpdatesTheFirstMemberInTheOriginalIterationOrder() {
        // Copying the set into a HashSet before selecting the first member would rename South instead of North.
        final ImmutableBook book = read(ImmutableBook.class, "regions.name", "West");
        assertEquals(List.of("East", "South", "West"), book.regions.stream().map(region -> region.name).sorted().toList());
        assertTrue(book.regions.stream().allMatch(book.regions::contains));
    }

    @Test
    void immutableSortedSetKeepsItsComparatorForNonComparableElements() {
        final ImmutableBook book = read(ImmutableBook.class, "cities.city", "Rome", "cities.zip", 100L);
        assertAddress(List.copyOf(book.cities), "Rome", 100L);
        final Address paris = new Address();
        paris.setCity("Paris");
        assertTrue(book.cities.comparator().compare(paris, book.cities.first()) < 0);
    }

    @Test
    void siblingColumnsPopulateSequencedAndImmutableCollections() {
        final AddressGroups groups = read(AddressGroups.class, "all.city", "Paris", "unique.city", "Rome", "snapshot.city", "Berlin", "all.zip", 75001L,
                "unique.zip", 100L, "snapshot.zip", 10115L);
        assertAddress(List.copyOf(groups.all()), "Paris", 75001L);
        assertAddress(List.copyOf(groups.unique()), "Rome", 100L);
        assertAddress(List.copyOf(groups.snapshot()), "Berlin", 10115L);
    }

    @Test
    public void builderCombinesSiblingColumnsThroughRootAndNestedCollections() {
        final BuiltPerson person = read(BuiltPerson.class, "addresses.city", "London", "book.addresses.city", "Paris", "addresses.zip", 10L,
                "book.addresses.zip", 75001L);
        assertAddress(person.getAddresses(), "London", 10L);
        assertAddress(person.getBook().getAddresses(), "Paris", 75001L);
    }

    @Test
    public void getterOnlyIntermediatesArePopulatedOnlyWhenPresent() {
        final ReadOnlyOwner owner = read(ReadOnlyOwner.class, "missing.addresses.city", "London", "present.addresses.city", "Paris", "present.addresses.zip",
                75001L);
        assertNull(owner.getMissing());
        assertAddress(owner.getPresent().getAddresses(), "Paris", 75001L);
    }

    private static void assertAddress(final List<Address> addresses, final String city, final long zip) {
        assertEquals(1, addresses.size());
        assertEquals(city, addresses.getFirst().getCity());
        assertEquals(zip, addresses.getFirst().getZip());
    }

    @Test
    public void testDottedColumn_CollectionIntermediate_WritesFirstElement() {
        final PlainBookOwner plain = read(PlainBookOwner.class, "book.addresses.city", "Paris");

        assertEquals(1, plain.getBook().getAddresses().size());
        assertEquals("Paris", plain.getBook().getAddresses().get(0).getCity());

        final List<Address> addresses = read(CopyingGetterBookOwner.class, "book.addresses.city", "Paris").getBook().getAddresses();

        assertEquals(1, addresses == null ? 0 : addresses.size());
        assertEquals("Paris", addresses.get(0).getCity());
    }

    @Test
    public void testDottedColumns_RecordTarget_WritesIntoNestedBean() {
        final RecordPerson person = read(RecordPerson.class, "id", "1", "address.city", "Paris", "address.zip", 75001L);

        assertEquals("1", person.id());
        assertEquals("Paris", person.address().getCity());
        assertEquals(75001L, person.address().getZip());
    }

    @Test
    public void testDottedColumn_NestedRecordStillRejected() {
        // Documented: a nested bean the path has to create needs a no-argument constructor; the exception type is unchanged.
        assertThrows(IllegalArgumentException.class, () -> read(PointHolder.class, "point.x", "1"));
    }
}
