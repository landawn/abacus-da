package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.SequencedCollection;
import java.util.SequencedSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.annotation.AccessFieldByMethod;
import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ImmutableCollection;
import com.landawn.abacus.util.ImmutableSet;
import com.landawn.abacus.util.ImmutableSortedSet;

/**
 * Dotted-path column mapping contracts for {@link BigQueryExecutor} across beans, copying accessors, builders, records,
 * collections, terminal property metadata, and bean-class {@code Dataset} parity.
 */
public class BigQueryDottedPathMappingTest extends BigQueryExecutorTestSupport {

    private static final FieldList INNER_FIELDS = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("qty", StandardSQLTypeName.INT64));
    private static final FieldList COUNT_FIELDS = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));

    // ---------------------------------------------------------------------------------------------------------------------
    // Dotted columns into plain beans, copying accessors, builders, and records
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void dottedColumnsPlainSetterAssignsIntoOneInstance() {
        final PlainPerson person = read(PlainPerson.class, "address.city", "Rome", "address.zip", 100L);

        assertEquals("Rome", person.getAddress().getCity());
        assertEquals(100L, person.getAddress().getZip());
    }

    @Test
    public void dottedColumnUnresolvablePathIsIgnored() {
        final PlainPerson person = read(PlainPerson.class, "missing.city", "Rome");

        assertNull(person.getAddress());
    }

    @Test
    public void dottedColumnReadOnlyLeafCreatesNoIntermediate() {
        final CopyingPerson person = read(CopyingPerson.class, "address.label", "x");

        assertNull(person.getAddress());
    }

    @Test
    public void dottedReadOnlyPropertyIsSkippedWhileWritableSiblingIsMapped() {
        final FieldList fields = FieldList.of(Field.of("nested.computed", StandardSQLTypeName.STRING), Field.of("nested.id", StandardSQLTypeName.INT64));
        final FieldValueList row = FieldValueList.of(Arrays.asList(verifyCell("from query"), verifyCell("7")), fields);

        final ReadOnlyRoot result = BigQueryExecutor.toEntity(fields, row, ReadOnlyRoot.class);

        assertNotNull(result.getNested());
        assertEquals("local", result.getNested().getComputed());
        assertEquals(7L, result.getNested().getId());
    }

    @Test
    public void dottedPropertiesUseTerminalPropertyMetadataForBigQueryValues() {
        final FieldList locationFields = FieldList.of(Field.of("lat", StandardSQLTypeName.INT64), Field.of("lng", StandardSQLTypeName.INT64));
        final FieldList boxFields = FieldList.of(Field.of("value", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.of("nested.count", StandardSQLTypeName.INT64), Field.of("nested.seen_at", StandardSQLTypeName.TIMESTAMP),
                Field.of("nested.data", StandardSQLTypeName.BYTES), fixBqRepeatedField("nested.codes", StandardSQLTypeName.INT64),
                fixBq2Struct("nested.location", locationFields), fixBq2Struct("nested.boxed", boxFields));
        final FieldValueList row = FieldValueList.of(Arrays.asList(verifyCell("7"), verifyCell("1718900000.123456"), verifyCell("AQID"),
                fixBqRepeated(verifyCell("1"), verifyCell("2")), fixBqRecord(verifyCell("10"), verifyCell("20")), fixBqRecord(verifyCell("9"))), fields);

        final DottedRoot result = BigQueryExecutor.toEntity(fields, row, DottedRoot.class);

        assertNotNull(result.getNested());
        assertEquals(7L, result.getNested().getCount());
        assertEquals(Instant.ofEpochSecond(1_718_900_000L, 123_456_000L), result.getNested().getSeenAt());
        assertArrayEquals(new byte[] { 1, 2, 3 }, result.getNested().getData());
        assertEquals(Arrays.asList(1L, 2L), result.getNested().getCodes());
        assertEquals(10L, result.getNested().getLocation().getLat());
        assertEquals(20L, result.getNested().getLocation().getLng());
        assertEquals(Long.valueOf(9), result.getNested().getBoxed().getValue());
    }

    @Test
    public void dottedColumnsCopyingSetterKeepsEveryValue() {
        final CopyingPerson person = read(CopyingPerson.class, "id", "1", "address.city", "Paris", "address.zip", 75001L);

        assertEquals("1", person.getId());
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals(75001L, person.getAddress().getZip());
    }

    @Test
    public void dottedColumnCopyingSetterSingleColumn() {
        final CopyingPerson person = read(CopyingPerson.class, "address.city", "Paris");

        assertEquals("Paris", person.getAddress().getCity());
        assertNull(person.getAddress().getZip());
    }

    @Test
    public void dottedColumnsCopyingSettersNestedTwoLevels() {
        final CopyingCompany company = read(CopyingCompany.class, "owner.address.city", "Oslo", "owner.id", "7");

        assertEquals("Oslo", company.getOwner().getAddress().getCity());
        assertEquals("7", company.getOwner().getId());
    }

    @Test
    public void dottedColumnsCopyingGetterKeepsValueOfCreatedBean() {
        final CopyingGetterPerson person = read(CopyingGetterPerson.class, "address.city", "Paris", "address.zip", 75001L);

        assertEquals("Paris", person.storedAddress().getCity());
        assertEquals(75001L, person.storedAddress().getZip());
    }

    @Test
    public void dottedColumnsCopyingAccessorsKeepEveryValue() {
        final CopyingAccessorsPerson person = read(CopyingAccessorsPerson.class, "address.city", "Paris", "address.zip", 75001L);

        assertEquals("Paris", person.storedAddress().getCity());
        assertEquals(75001L, person.storedAddress().getZip());
    }

    @Test
    public void dottedColumnCopyingGettersNestedTwoLevels() {
        final CopyingGetterCompany company = read(CopyingGetterCompany.class, "owner.address.city", "Oslo");

        assertEquals("Oslo", company.storedOwner().storedAddress().getCity());
    }

    @Test
    public void dottedColumnsBuilderTargetWriteIntoOneNestedBean() {
        final BuiltPerson person = read(BuiltPerson.class, "id", "1", "address.city", "Paris", "address.zip", 75001L);

        assertEquals("1", person.getId());
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals(75001L, person.getAddress().getZip());

        assertEquals("1", read(BuiltPerson.class, "id", "1").getId());
        assertNull(read(BuiltPerson.class, "id", "1").getAddress());
    }

    @Test
    public void completeStructsAndRepeatedStructsSupplySubsequentDottedBuilderColumns() {
        final FieldList city = FieldList.of(Field.of("city", StandardSQLTypeName.STRING));
        final FieldList fields = FieldList.of(Field.of("address.city", StandardSQLTypeName.STRING),
                Field.newBuilder("address", StandardSQLTypeName.STRUCT, city).build(), Field.of("address.zip", StandardSQLTypeName.INT64),
                Field.newBuilder("addresses", StandardSQLTypeName.STRUCT, city).setMode(Field.Mode.REPEATED).build(),
                Field.of("addresses.zip", StandardSQLTypeName.INT64));
        final FieldValue paris = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(List.of(verifyCell("Paris")), city));
        final FieldValue oslo = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(List.of(verifyCell("Oslo")), city));
        final FieldValueList row = FieldValueList.of(
                List.of(verifyCell("old"), paris, verifyCell("75001"), FieldValue.of(FieldValue.Attribute.REPEATED, List.of(oslo, paris)), verifyCell("100")),
                fields);

        final BuiltPerson person = BigQueryExecutor.toEntity(fields, row, BuiltPerson.class);
        assertEquals("Paris", person.getAddress().getCity());
        assertEquals(75001L, person.getAddress().getZip());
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
    public void builderCombinesSiblingColumnsThroughRootAndNestedCollections() {
        final BuiltPerson person = read(BuiltPerson.class, "addresses.city", "London", "book.addresses.city", "Paris", "addresses.zip", 10L,
                "book.addresses.zip", 75001L);
        assertAddress(person.getAddresses(), "London", 10L);
        assertAddress(person.getBook().getAddresses(), "Paris", 75001L);
    }

    @Test
    public void dottedColumnsRecordTargetWritesIntoNestedBean() {
        final RecordPerson person = read(RecordPerson.class, "id", "1", "address.city", "Paris", "address.zip", 75001L);

        assertEquals("1", person.id());
        assertEquals("Paris", person.address().getCity());
        assertEquals(75001L, person.address().getZip());
    }

    @Test
    public void dottedColumnCannotCreateNestedRecordButStructCan() {
        final FieldList dotted = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("addr.city", StandardSQLTypeName.STRING));
        final FieldValueList dottedRow = FieldValueList.of(Arrays.asList(verifyCell("n"), verifyCell("SF")), dotted);
        final FieldList sub = FieldList.of(Field.of("city", StandardSQLTypeName.STRING));
        final FieldList struct = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("addr", StandardSQLTypeName.STRUCT, sub));
        final FieldValueList structRow = FieldValueList.of(Arrays.asList(verifyCell("n"), fixBqRecord(verifyCell("SF"))), struct);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(dotted, dottedRow, AddrRecordHolder.class)),
                () -> assertEquals(new CityRecord("SF"), BigQueryExecutor.toEntity(struct, structRow, AddrRecordHolder.class).getAddr()));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Dotted paths through collection, sorted, sequenced, and immutable intermediates
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void collectionPathWritesBackThroughCopyingAccessors() {
        final CopyingBookOwner owner = read(CopyingBookOwner.class, "book.addresses.city", "Paris", "book.addresses.zip", 75001L);
        assertAddress(owner.getBook().getAddresses(), "Paris", 75001L);
    }

    @Test
    public void dottedColumnCollectionIntermediateWritesFirstElement() {
        final PlainBookOwner plain = read(PlainBookOwner.class, "book.addresses.city", "Paris");
        assertEquals(1, plain.getBook().getAddresses().size());
        assertEquals("Paris", plain.getBook().getAddresses().get(0).getCity());

        final List<Address> addresses = read(CopyingGetterBookOwner.class, "book.addresses.city", "Paris").getBook().getAddresses();
        assertEquals(1, addresses == null ? 0 : addresses.size());
        assertEquals("Paris", addresses.get(0).getCity());
    }

    @Test
    public void dottedPathThroughCollectionPropertyWritesTheFirstElement() {
        final List<Address> prefilled = readCity(PrefilledAddressList.class).getAddresses();
        final List<Address> empty = readCity(EmptyAddressList.class).getAddresses();
        final List<Address> missing = readCity(AddressList.class).getAddresses();
        final List<Address> built = readCity(BuiltAddressList.class).getAddresses();

        assertAll(() -> assertEquals(2, prefilled.size()), () -> assertEquals("Paris", prefilled.get(0).getCity()),
                () -> assertEquals("second", prefilled.get(1).getCity()), () -> assertEquals(1, empty.size()),
                () -> assertEquals("Paris", empty.get(0).getCity()), () -> assertEquals(1, missing.size()),
                () -> assertEquals("Paris", missing.get(0).getCity()), () -> assertEquals(1, built.size()),
                () -> assertEquals("Paris", built.getFirst().getCity()));
    }

    @Test
    public void getterOnlyIntermediatesArePopulatedOnlyWhenPresent() {
        final ReadOnlyOwner owner = read(ReadOnlyOwner.class, "missing.addresses.city", "London", "present.addresses.city", "Paris", "present.addresses.zip",
                75001L);
        assertNull(owner.getMissing());
        assertAddress(owner.getPresent().getAddresses(), "Paris", 75001L);
    }

    @Test
    public void rewritingTheFirstAddressInASortedSetRestoresItsOrdering() {
        final SortedBook book = read(SortedBook.class, "addresses.city", "Rome");
        assertEquals(List.of("Paris", "Rome"), book.addresses.stream().map(Address::getCity).toList());
    }

    @Test
    public void dottedColumnsUseTheInheritedElementForNewAndExistingCollections() {
        final InheritedBook book = read(InheritedBook.class, "addresses.zip", 75001L, "cities.city", "Rome", "addresses.city", "Paris");
        assertAddress(book.addresses, "Paris", 75001L);
        assertEquals(List.of("Paris", "Rome"), book.cities.stream().map(Address::getCity).toList());
    }

    @Test
    public void dottedColumnsReplaceAnEmptyImmutableCollectionWhenWritable() {
        final InheritedBook book = read(InheritedBook.class, "archived.city", "Paris", "archived.zip", 75001L);
        assertAddress(List.copyOf(book.archived), "Paris", 75001L);
    }

    @Test
    public void immutableSetUpdatesTheFirstMemberInTheOriginalIterationOrder() {
        final ImmutableBook book = read(ImmutableBook.class, "regions.name", "West");
        assertEquals(List.of("East", "South", "West"), book.regions.stream().map(region -> region.name).sorted().toList());
        assertTrue(book.regions.stream().allMatch(book.regions::contains));
    }

    @Test
    public void immutableSortedSetKeepsItsComparatorForNonComparableElements() {
        final ImmutableBook book = read(ImmutableBook.class, "cities.city", "Rome", "cities.zip", 100L);
        assertAddress(List.copyOf(book.cities), "Rome", 100L);
        final Address paris = new Address();
        paris.setCity("Paris");
        assertTrue(book.cities.comparator().compare(paris, book.cities.first()) < 0);
    }

    @Test
    public void siblingColumnsPopulateSequencedAndImmutableCollections() {
        final AddressGroups groups = read(AddressGroups.class, "all.city", "Paris", "unique.city", "Rome", "snapshot.city", "Berlin", "all.zip", 75001L,
                "unique.zip", 100L, "snapshot.zip", 10115L);
        assertAddress(List.copyOf(groups.all()), "Paris", 75001L);
        assertAddress(List.copyOf(groups.unique()), "Rome", 100L);
        assertAddress(List.copyOf(groups.snapshot()), "Berlin", 10115L);
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Bean-class Dataset (extractData) parity with toList / list / stream for dotted columns
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void dottedInt64ColumnIsTypedByTheNestedProperty() {
        final List<Col> cols = List.of(col("id", StandardSQLTypeName.STRING, DottedPerson::getId, "p1"),
                col("address.zip", StandardSQLTypeName.INT64, p -> p.getAddress().getZip(), "42"));

        final List<DottedPerson> beans = BigQueryExecutor.toList(result(cols), DottedPerson.class);
        final Dataset dataset = BigQueryExecutor.extractData(result(cols), DottedPerson.class);

        assertEquals(Long.valueOf(42), beans.get(0).getAddress().getZip());
        assertEquals(Long.valueOf(42), dataset.getColumn("address.zip").get(0));
        assertEquals("p1", dataset.getColumn("id").get(0));
    }

    @Test
    public void plainAndDottedScalarColumnsAgreeWithTheBeanRead() {
        assertDatasetAgreesWithBeans(List.of(col("id", StandardSQLTypeName.STRING, DottedPerson::getId, "p1", "p2", null),
                col("age", StandardSQLTypeName.INT64, DottedPerson::getAge, "30", null, "31"),
                col("full_name", StandardSQLTypeName.STRING, DottedPerson::getFullName, "Ann Lee", null, "Bo"),
                col("visit_count", StandardSQLTypeName.INT64, DottedPerson::getVisits, "3", "4", null),
                col("address.city", StandardSQLTypeName.STRING, p -> p.getAddress().getCity(), "Oslo", null, "Rome"),
                col("address.zip", StandardSQLTypeName.INT64, p -> p.getAddress().getZip(), "42", null, "43"),
                col("address.num", StandardSQLTypeName.INT64, p -> p.getAddress().getNum(), "7", "8", null),
                col("address.amount", StandardSQLTypeName.NUMERIC, p -> p.getAddress().getAmount(), "12.50", null, "0.1"),
                col("address.flag", StandardSQLTypeName.BOOL, p -> p.getAddress().getFlag(), "true", "false", null),
                col("address.seenAt", StandardSQLTypeName.TIMESTAMP, p -> p.getAddress().getSeenAt(), "1700000000.123456", null, "1.0"),
                col("address.ts", StandardSQLTypeName.TIMESTAMP, p -> p.getAddress().getTs(), "1700000000.123456", null, "1.0"),
                col("address.day", StandardSQLTypeName.DATE, p -> p.getAddress().getDay(), "2026-11-21", null, "2020-02-29"),
                col("address.blob", StandardSQLTypeName.BYTES, p -> p.getAddress().getBlob(), "AQID", null, "/w=="),
                col("address.code", StandardSQLTypeName.INT64, p -> p.getAddress().code, "5", null, "6"),
                col("deep.address.zip", StandardSQLTypeName.INT64, p -> p.getDeep().getAddress().getZip(), "77", null, "78"),
                col("deep.address.amount", StandardSQLTypeName.NUMERIC, p -> p.getDeep().getAddress().getAmount(), "1.5", "2.5", null)));
    }

    @Test
    public void dottedPrimitiveLeafAgrees() {
        assertDatasetAgreesWithBeans(List.of(col("address.prim", StandardSQLTypeName.INT64, p -> p.getAddress().getPrim(), "9", "10")));
    }

    @Test
    public void nullCellOfPrimitiveLeafIsNullInTheDatasetAndTheDefaultInTheBean() {
        final List<Col> cols = List.of(col("address.zip", StandardSQLTypeName.INT64, p -> p.getAddress().getZip(), "1", "2"),
                col("address.prim", StandardSQLTypeName.INT64, p -> p.getAddress().getPrim(), "9", null));

        final List<DottedPerson> beans = BigQueryExecutor.toList(result(cols), DottedPerson.class);
        final Dataset dataset = BigQueryExecutor.extractData(result(cols), DottedPerson.class);

        assertEquals(9L, ((Number) beans.get(0).getAddress().getPrim()).longValue());
        assertEquals(0L, ((Number) beans.get(1).getAddress().getPrim()).longValue());
        assertEquals(9L, ((Number) dataset.getColumn("address.prim").get(0)).longValue());
        assertNull(dataset.getColumn("address.prim").get(1));
    }

    @Test
    public void dottedNamesAreNormalisedAsInTheBeanRead() {
        assertDatasetAgreesWithBeans(List.of(col("address.seen_at", StandardSQLTypeName.TIMESTAMP, p -> addr(p).getSeenAt(), "1700000000.5"),
                col("ADDRESS.ZIP", StandardSQLTypeName.INT64, p -> addr(p).getZip(), "42"),
                col("deep.address.NUM", StandardSQLTypeName.INT64, p -> p.getDeep().getAddress().getNum(), "3")));
    }

    @Test
    public void dottedGenericLeafAgrees() {
        final List<Col> cols = List.of(col("box.value", StandardSQLTypeName.INT64, p -> ((GenericBox<?>) p.getBox()).getValue(), "42", null),
                col("gbox.value", StandardSQLTypeName.INT64, p -> ((GenericBox<?>) p.getGbox()).getValue(), "43", null));

        assertDatasetAgreesWithBeans(cols);

        final List<DottedPerson> beans = BigQueryExecutor.toList(result(cols), DottedPerson.class);
        final Long boxed = beans.get(0).getBox().getValue();
        assertEquals(Long.valueOf(42), boxed);
    }

    @Test
    public void dottedRepeatedAndStructColumnsAgree() {
        final Field nums = fixBqRepeatedField("address.nums", StandardSQLTypeName.INT64);
        final Field inner = fixBq2Struct("address.inner", INNER_FIELDS);
        final Field counts = fixBq2Struct("address.counts", COUNT_FIELDS);
        final Field deepInner = fixBq2Struct("deep.address.inner", INNER_FIELDS);

        final List<Col> cols = List.of(
                new Col(nums, p -> p.getAddress().getNums(), fixBqRepeated(verifyCell("1"), verifyCell("2")), fixBqRepeated(), fixBqRepeated(verifyCell("3"))),
                new Col(inner, p -> p.getAddress().getInner(), fixBqRecord(verifyCell("a"), verifyCell("5")), verifyCell(null),
                        fixBqRecord(verifyCell(null), verifyCell("6"))),
                new Col(counts, p -> p.getAddress().getCounts(), fixBqRecord(verifyCell("1"), verifyCell("2")), verifyCell(null),
                        fixBqRecord(verifyCell("3"), verifyCell(null))),
                new Col(deepInner, p -> p.getDeep().getAddress().getInner(), fixBqRecord(verifyCell("d"), verifyCell("8")), verifyCell(null),
                        verifyCell(null)));

        assertDatasetAgreesWithBeans(cols);

        final Dataset dataset = BigQueryExecutor.extractData(result(cols), DottedPerson.class);
        assertEquals(List.of(1L, 2L), dataset.getColumn("address.nums").get(0));
        assertEquals(DottedInner.class, dataset.getColumn("address.inner").get(0).getClass());
        final Map<String, Long> expectedCounts = new LinkedHashMap<>();
        expectedCounts.put("a", 1L);
        expectedCounts.put("b", 2L);
        assertEquals(expectedCounts, dataset.getColumn("address.counts").get(0));
        assertEquals(Long.valueOf(8), ((DottedInner) dataset.getColumn("deep.address.inner").get(0)).getQty());
    }

    @Test
    public void dottedColumnsTheBeanReadIgnoresStayRaw() {
        final List<Col> cols = List.of(col("id", StandardSQLTypeName.STRING, DottedPerson::getId, "p1", "p2"),
                col("nope.zip", StandardSQLTypeName.INT64, p -> null, "42", null), col("attrs.zip", StandardSQLTypeName.INT64, p -> null, "43", null),
                col("address.nope", StandardSQLTypeName.INT64, p -> null, "44", null),
                col("address.computed", StandardSQLTypeName.STRING, p -> null, "abc", null));

        final List<DottedPerson> beans = BigQueryExecutor.toList(result(cols), DottedPerson.class);
        final Dataset dataset = BigQueryExecutor.extractData(result(cols), DottedPerson.class);

        assertEquals("p1", beans.get(0).getId());
        assertNull(beans.get(0).getAttrs());
        assertNull(beans.get(0).getAddress());

        assertEquals(Arrays.asList("42", null), dataset.getColumn("nope.zip"));
        assertEquals(Arrays.asList("43", null), dataset.getColumn("attrs.zip"));
        assertEquals(Arrays.asList("44", null), dataset.getColumn("address.nope"));
        assertEquals(Arrays.asList("abc", null), dataset.getColumn("address.computed"));
    }

    @Test
    public void dottedColumnThroughCollectionPropertyAgrees() {
        assertDatasetAgreesWithBeans(List.of(col("addresses.zip", StandardSQLTypeName.INT64, p -> p.getAddresses().get(0).getZip(), "42", "43"),
                col("addresses.amount", StandardSQLTypeName.NUMERIC, p -> p.getAddresses().get(0).getAmount(), "1.25", "2.5")));
    }

    @Test
    public void executorQueryDatasetAgreesWithListAndStream() throws Exception {
        final List<Col> cols = List.of(col("id", StandardSQLTypeName.STRING, DottedPerson::getId, "p1"),
                col("address.zip", StandardSQLTypeName.INT64, p -> p.getAddress().getZip(), "42"),
                col("address.amount", StandardSQLTypeName.NUMERIC, p -> p.getAddress().getAmount(), "12.50"));
        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenAnswer(inv -> result(cols));
        final BigQueryExecutor exec = new BigQueryExecutor(client);

        final Dataset dataset = exec.query(DottedPerson.class, "SELECT 1");
        final DottedPerson listed = exec.list(DottedPerson.class, "SELECT 1").get(0);
        final DottedPerson streamed = exec.stream(DottedPerson.class, "SELECT 1").toList().get(0);

        assertNotNull(listed.getAddress());
        assertEquals(listed.getAddress().getZip(), dataset.getColumn("address.zip").get(0));
        assertEquals(streamed.getAddress().getZip(), dataset.getColumn("address.zip").get(0));
        assertEquals(new BigDecimal("12.50"), dataset.getColumn("address.amount").get(0));
        assertEquals(listed.getAddress().getAmount(), dataset.getColumn("address.amount").get(0));
        assertSame(Long.class, dataset.getColumn("address.zip").get(0).getClass());
        assertArrayEquals(new Object[] { "p1" }, dataset.getColumn("id").toArray());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Helpers & fixture types
    // ---------------------------------------------------------------------------------------------------------------------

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

    private static <T> T readCity(final Class<T> targetClass) {
        final FieldList fields = FieldList.of(Field.of("addresses.city", StandardSQLTypeName.STRING));
        return BigQueryExecutor.toEntity(fields, FieldValueList.of(List.of(verifyCell("Paris")), fields), targetClass);
    }

    private static void assertAddress(final List<Address> addresses, final String city, final long zip) {
        assertEquals(1, addresses.size());
        assertEquals(city, addresses.getFirst().getCity());
        assertEquals(zip, addresses.getFirst().getZip());
    }

    private static AddressBook copyBook(final AddressBook book) {
        final AddressBook copy = new AddressBook();
        if (book.getAddresses() != null) {
            copy.setAddresses(book.getAddresses().stream().map(Address::new).toList());
        }
        return copy;
    }

    private record Col(Field field, Function<DottedPerson, Object> property, FieldValue... cells) {
    }

    private static Col col(final String name, final StandardSQLTypeName type, final Function<DottedPerson, Object> property, final String... texts) {
        return new Col(Field.of(name, type), property, Arrays.stream(texts).map(BigQueryExecutorTestSupport::verifyCell).toArray(FieldValue[]::new));
    }

    private static TableResult result(final FieldList fields, final List<FieldValueList> rows) {
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(fields));
        when(result.getTotalRows()).thenReturn((long) rows.size());
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        when(result.iterateAll()).thenReturn(rows);
        when(result.getValues()).thenReturn(rows);
        return result;
    }

    private static TableResult result(final List<Col> cols) {
        final List<Field> fieldList = new ArrayList<>();
        cols.forEach(c -> fieldList.add(c.field()));
        final FieldList fields = FieldList.of(fieldList);
        final int rowCount = cols.get(0).cells().length;
        final List<FieldValueList> rows = new ArrayList<>();

        for (int r = 0; r < rowCount; r++) {
            final List<FieldValue> cells = new ArrayList<>();
            for (final Col c : cols) {
                cells.add(c.cells()[r]);
            }
            rows.add(FieldValueList.of(cells, fields));
        }

        return result(fields, rows);
    }

    private static <A> A nav(final DottedPerson p, final Function<DottedPerson, A> f) {
        try {
            return f.apply(p);
        } catch (final NullPointerException e) {
            return null;
        }
    }

    private static DottedLeaf addr(final DottedPerson p) {
        return p.getAddress() == null ? new DottedLeaf() : p.getAddress();
    }

    private static void assertDatasetAgreesWithBeans(final List<Col> cols) {
        final List<DottedPerson> beans = BigQueryExecutor.toList(result(cols), DottedPerson.class);
        final Dataset dataset = BigQueryExecutor.extractData(result(cols), DottedPerson.class);
        final List<String> failures = new ArrayList<>();

        assertEquals(beans.size(), dataset.size());

        for (final Col c : cols) {
            final String name = c.field().getName();
            final List<Object> column = dataset.getColumn(name);

            for (int r = 0; r < beans.size(); r++) {
                final Object expected = nav(beans.get(r), c.property());
                final Object actual = column.get(r);
                final boolean same = expected instanceof byte[] && actual instanceof byte[] ? Arrays.equals((byte[]) expected, (byte[]) actual)
                        : Objects.equals(expected, actual) && (expected == null || expected.getClass() == actual.getClass());

                if (!same) {
                    failures.add(name + "[" + r + "]: bean " + describe(expected) + ", dataset " + describe(actual));
                }
            }
        }

        assertEquals(List.of(), failures);
    }

    private static String describe(final Object value) {
        return value == null ? "null" : value.getClass().getName() + " " + (value instanceof byte[] ? Arrays.toString((byte[]) value) : String.valueOf(value));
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

    public record CityRecord(String city) {
    }

    public static class AddrRecordHolder {
        private String name;
        private CityRecord addr;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public CityRecord getAddr() {
            return addr;
        }

        public void setAddr(final CityRecord addr) {
            this.addr = addr;
        }
    }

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

    public record RecordPerson(String id, Address address) {
    }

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

    public record AddressGroups(SequencedCollection<Address> all, SequencedSet<Address> unique, ImmutableCollection<Address> snapshot) {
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
        public ImmutableSortedSet<Address> cities = ImmutableSortedSet.wrap(new TreeSet<>(Comparator.comparing(Address::getCity)));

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

    public static class AddressList {
        private List<Address> addresses;

        public AddressList() {
        }

        public List<Address> getAddresses() {
            return addresses;
        }

        public void setAddresses(final List<Address> addresses) {
            this.addresses = addresses;
        }
    }

    public static class PrefilledAddressList extends AddressList {
        public PrefilledAddressList() {
            final Address first = new Address();
            first.setCity("old");
            final Address second = new Address();
            second.setCity("second");
            setAddresses(new ArrayList<>(List.of(first, second)));
        }
    }

    public static class EmptyAddressList extends AddressList {
        public EmptyAddressList() {
            setAddresses(new ArrayList<>());
        }
    }

    public static final class BuiltAddressList {
        private final List<Address> addresses;

        BuiltAddressList(final List<Address> addresses) {
            this.addresses = addresses;
        }

        public List<Address> getAddresses() {
            return addresses;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static final class Builder {
            private List<Address> addresses;

            public Builder addresses(final List<Address> addresses) {
                this.addresses = addresses;
                return this;
            }

            public BuiltAddressList build() {
                return new BuiltAddressList(addresses);
            }
        }
    }

    public static class DottedRoot {
        private DottedNested nested;

        public DottedNested getNested() {
            return nested;
        }

        public void setNested(final DottedNested nested) {
            this.nested = nested;
        }
    }

    public static class DottedNested {
        private long count;
        private Instant seenAt;
        private byte[] data;
        private List<Long> codes;
        private DottedLocation location;
        private GenericBox<Long> boxed;

        public long getCount() {
            return count;
        }

        public void setCount(final long count) {
            this.count = count;
        }

        public Instant getSeenAt() {
            return seenAt;
        }

        public void setSeenAt(final Instant seenAt) {
            this.seenAt = seenAt;
        }

        public byte[] getData() {
            return data;
        }

        public void setData(final byte[] data) {
            this.data = data;
        }

        public List<Long> getCodes() {
            return codes;
        }

        public void setCodes(final List<Long> codes) {
            this.codes = codes;
        }

        public DottedLocation getLocation() {
            return location;
        }

        public void setLocation(final DottedLocation location) {
            this.location = location;
        }

        public GenericBox<Long> getBoxed() {
            return boxed;
        }

        public void setBoxed(final GenericBox<Long> boxed) {
            this.boxed = boxed;
        }
    }

    public static class DottedLocation {
        private long lat;
        private long lng;

        public long getLat() {
            return lat;
        }

        public void setLat(final long lat) {
            this.lat = lat;
        }

        public long getLng() {
            return lng;
        }

        public void setLng(final long lng) {
            this.lng = lng;
        }
    }

    public static class ReadOnlyRoot {
        private ReadOnlyWithBackingField nested;

        public ReadOnlyWithBackingField getNested() {
            return nested;
        }

        public void setNested(final ReadOnlyWithBackingField nested) {
            this.nested = nested;
        }
    }

    @Entity
    public static class ReadOnlyWithBackingField {
        private long id;
        @AccessFieldByMethod
        private String computed = "local";

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public String getComputed() {
            return computed;
        }
    }

    public static class DottedInner {
        private String name;
        private Long qty;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Long getQty() {
            return qty;
        }

        public void setQty(final Long qty) {
            this.qty = qty;
        }

        @Override
        public boolean equals(final Object obj) {
            return obj instanceof final DottedInner other && Objects.equals(name, other.name) && Objects.equals(qty, other.qty);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, qty);
        }

        @Override
        public String toString() {
            return "DottedInner(" + name + ", " + qty + ")";
        }
    }

    public static class GenericBox<T> {
        private T value;

        public T getValue() {
            return value;
        }

        public void setValue(final T value) {
            this.value = value;
        }
    }

    public static class LongGenericBox extends GenericBox<Long> {
    }

    public static class DottedLeaf {
        private String city;
        private Long zip;
        private Integer num;
        private long prim;
        private BigDecimal amount;
        private Boolean flag;
        private Instant seenAt;
        private java.sql.Timestamp ts;
        private LocalDate day;
        private byte[] blob;
        private List<Long> nums;
        private DottedInner inner;
        private Map<String, Long> counts;
        public Long code;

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

        public Integer getNum() {
            return num;
        }

        public void setNum(final Integer num) {
            this.num = num;
        }

        public long getPrim() {
            return prim;
        }

        public void setPrim(final long prim) {
            this.prim = prim;
        }

        public BigDecimal getAmount() {
            return amount;
        }

        public void setAmount(final BigDecimal amount) {
            this.amount = amount;
        }

        public Boolean getFlag() {
            return flag;
        }

        public void setFlag(final Boolean flag) {
            this.flag = flag;
        }

        public Instant getSeenAt() {
            return seenAt;
        }

        public void setSeenAt(final Instant seenAt) {
            this.seenAt = seenAt;
        }

        public java.sql.Timestamp getTs() {
            return ts;
        }

        public void setTs(final java.sql.Timestamp ts) {
            this.ts = ts;
        }

        public LocalDate getDay() {
            return day;
        }

        public void setDay(final LocalDate day) {
            this.day = day;
        }

        public byte[] getBlob() {
            return blob;
        }

        public void setBlob(final byte[] blob) {
            this.blob = blob;
        }

        public List<Long> getNums() {
            return nums;
        }

        public void setNums(final List<Long> nums) {
            this.nums = nums;
        }

        public DottedInner getInner() {
            return inner;
        }

        public void setInner(final DottedInner inner) {
            this.inner = inner;
        }

        public Map<String, Long> getCounts() {
            return counts;
        }

        public void setCounts(final Map<String, Long> counts) {
            this.counts = counts;
        }

        public Long getComputed() {
            return 7L;
        }
    }

    public static class DottedWrapper {
        private DottedLeaf address;

        public DottedLeaf getAddress() {
            return address;
        }

        public void setAddress(final DottedLeaf address) {
            this.address = address;
        }
    }

    public static class DottedPerson {
        private String id;
        private Long age;
        @Column("full_name")
        private String fullName;
        @Column("visit_count")
        private Long visits;
        private DottedLeaf address;
        private DottedWrapper deep;
        private Map<String, Object> attrs;
        private List<DottedLeaf> addresses;
        private LongGenericBox box;
        private GenericBox<Long> gbox;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Long getAge() {
            return age;
        }

        public void setAge(final Long age) {
            this.age = age;
        }

        public String getFullName() {
            return fullName;
        }

        public void setFullName(final String fullName) {
            this.fullName = fullName;
        }

        public Long getVisits() {
            return visits;
        }

        public void setVisits(final Long visits) {
            this.visits = visits;
        }

        public DottedLeaf getAddress() {
            return address;
        }

        public void setAddress(final DottedLeaf address) {
            this.address = address;
        }

        public DottedWrapper getDeep() {
            return deep;
        }

        public void setDeep(final DottedWrapper deep) {
            this.deep = deep;
        }

        public Map<String, Object> getAttrs() {
            return attrs;
        }

        public void setAttrs(final Map<String, Object> attrs) {
            this.attrs = attrs;
        }

        public List<DottedLeaf> getAddresses() {
            return addresses;
        }

        public void setAddresses(final List<DottedLeaf> addresses) {
            this.addresses = addresses;
        }

        public LongGenericBox getBox() {
            return box;
        }

        public void setBox(final LongGenericBox box) {
            this.box = box;
        }

        public GenericBox<Long> getGbox() {
            return gbox;
        }

        public void setGbox(final GenericBox<Long> gbox) {
            this.gbox = gbox;
        }
    }
}
