package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.MockedStatic;

import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.JsonXmlField;
import com.landawn.abacus.query.Filters;
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.ListMultimap;
import com.landawn.abacus.util.N;

public class BigQueryStructuredMappingTest extends BigQueryExecutorTestSupport {

    // Row and entity mapping

    // Regression: extractData must unwrap REPEATED columns the same way — the Dataset cell is a List
    // of plain values, not a List of FieldValue wrappers.
    @Test
    public void testExtractData_UnwrapsRepeatedFieldValues_EntityTarget() {
        final Field idField = Field.of("id", StandardSQLTypeName.INT64);
        final Field tagsField = Field.newBuilder("tags", StandardSQLTypeName.STRING).setMode(Field.Mode.REPEATED).build();
        final FieldList fields = FieldList.of(idField, tagsField);
        final Schema schema = Schema.of(fields);

        final List<FieldValueList> rows = new ArrayList<>();
        rows.add(FieldValueList.of(
                Arrays.asList(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "7"),
                        FieldValue.of(FieldValue.Attribute.REPEATED,
                                Arrays.asList(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "a"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "b")))),
                fields));

        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.getSchema()).thenReturn(schema);
        when(mockTableResult.iterateAll()).thenReturn(rows);

        final Dataset dataset = BigQueryExecutor.extractData(mockTableResult, TestEntityWithTags.class);

        assertEquals(1, dataset.size());
        assertEquals(Arrays.asList("a", "b"), dataset.getColumn("tags").get(0));
    }

    // A getter-only property inherited from an @Entity superclass is in propInfoList, so insert/update write it and the
    // generated SELECT projects it; reading that column back threw UnsupportedOperationException for the whole row.
    @Test
    public void testGetterOnlyPropertyColumnIsSkippedOnRead() throws Exception {
        when(mockTableResult.getSchema()).thenReturn(null);
        when(mockTableResult.getTotalRows()).thenReturn(0L);
        when(mockTableResult.iterateAll()).thenReturn(new ArrayList<>());
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(mockTableResult);
        executor.list(ComputedSubEntity.class, Filters.eq("id", "1"));
        assertTrue(captureGeneratedSql().contains("computed"), "the generated SELECT projects the getter-only column");

        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.STRING), Field.of("name", StandardSQLTypeName.STRING),
                Field.of("computed", StandardSQLTypeName.STRING));
        final FieldValueList row = FieldValueList.of(Arrays.asList(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1"),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "n"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "c-n")), fields);

        final ComputedSubEntity entity = BigQueryExecutor.toEntity(fields, row, ComputedSubEntity.class);
        assertEquals("1", entity.getId());
        assertEquals("n", entity.getName());
        assertEquals("c-n", entity.getComputed());
    }

    // Pins (unchanged behavior): a non-repeated STRUCT carrying its schema, without REPEATED sub-fields, reads as before on
    // every path; an Object target keeps the raw record; a FieldValueList-typed property keeps the raw STRUCT or REPEATED
    // value (which is a FieldValueList as the client decodes it).
    @Test
    public void testNonRepeatedStructAndRawFieldValueListPropertiesUnchanged() throws Exception {
        final FieldList homeFields = FieldList.of(Field.of("city", StandardSQLTypeName.STRING),
                Field.newBuilder("loc", StandardSQLTypeName.STRUCT, fixBqLocFields()).build());
        final FieldList fields = FieldList.of(Field.newBuilder("home", StandardSQLTypeName.STRUCT, homeFields).build());
        final FieldValue home = FieldValue.of(FieldValue.Attribute.RECORD,
                FieldValueList.of(Arrays.asList(verifyCell("Home"),
                        FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(verifyCell("1.0"), verifyCell("2.0")), fixBqLocFields()))),
                        homeFields));
        final FieldValueList row = FieldValueList.of(Arrays.asList(home), fields);

        assertEquals(2.0, BigQueryExecutor.toEntity(fields, row, FixBqHomeHolder.class).getHome().getLoc().getLng());
        final Map<?, ?> map = (Map<?, ?>) BigQueryExecutor.toMap(fields, row).get("home");
        assertEquals("2.0", ((Map<?, ?>) map.get("loc")).get("lng"));

        fixBqStubResult(fields, row);
        assertEquals(map, BigQueryExecutor.toList(mockTableResult, Map.class).get(0).get("home"));
        assertEquals(Arrays.asList("Home", Arrays.asList("1.0", "2.0")), BigQueryExecutor.toList(mockTableResult, List.class).get(0).get(0));
        assertEquals("Home", ((Object[]) BigQueryExecutor.toList(mockTableResult, Object[].class).get(0)[0])[0]);
        assertEquals("Home", executor.queryForSingleValue(FixBqHome.class, "SELECT home FROM t").get().getCity());
        assertEquals(map, executor.queryForSingleValue(Map.class, "SELECT home FROM t").get());
        assertSame(home.getValue(), executor.queryForSingleValue(Object.class, "SELECT home FROM t").get());
        assertSame(home.getValue(), BigQueryExecutor.toList(mockTableResult, Object.class).get(0));
        assertEquals("Home", ((Object[]) BigQueryExecutor.extractData(mockTableResult, null).getColumn("home").get(0))[0]);

        final FieldList rawFields = FieldList.of(fields.get(0), fixBqRepeatedField("tags", StandardSQLTypeName.STRING));
        final FieldValue tags = fixBqRepeated(verifyCell("a"));
        final FieldValueList rawRow = FieldValueList.of(Arrays.asList(home, tags), rawFields);
        final FixBqRaw raw = BigQueryExecutor.toEntity(rawFields, rawRow, FixBqRaw.class);
        assertSame(home.getValue(), raw.getHome());
        assertSame(tags.getValue(), raw.getTags());

        fixBqStubResult(rawFields, rawRow);
        final Dataset ds = BigQueryExecutor.extractData(mockTableResult, FixBqRaw.class);
        assertSame(home.getValue(), ds.getColumn("home").get(0));
        assertSame(tags.getValue(), ds.getColumn("tags").get(0));
    }

    // A non-repeated STRUCT is read with its column's sub-schema whether or not the record carries one (the client attaches
    // it outside REPEATED values only), including a REPEATED sub-field inside it, on every read path.
    @Test
    public void testNonRepeatedStructReadWithColumnSchemaWithOrWithoutAttachedSchema() throws Exception {
        final FieldList homeFields = FieldList.of(Field.of("city", StandardSQLTypeName.STRING),
                Field.newBuilder("loc", StandardSQLTypeName.STRUCT, fixBqLocFields()).build(), fixBqRepeatedField("codes", StandardSQLTypeName.INT64));
        final FieldList fields = FieldList.of(Field.newBuilder("home", StandardSQLTypeName.STRUCT, homeFields).build());
        final FieldValue attached = FieldValue.of(FieldValue.Attribute.RECORD,
                FieldValueList.of(Arrays.asList(verifyCell("Home"),
                        FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(verifyCell("1.0"), verifyCell("2.0")), fixBqLocFields())),
                        fixBqRepeated(verifyCell("5"))), homeFields));
        final FieldValue detached = fixBqRecord(verifyCell("Home"), fixBqRecord(verifyCell("1.0"), verifyCell("2.0")), fixBqRepeated(verifyCell("5")));

        for (final FieldValue home : Arrays.asList(attached, detached)) {
            final FieldValueList row = FieldValueList.of(Arrays.asList(home), fields);
            final FixBqHome bean = BigQueryExecutor.toEntity(fields, row, FixBqHomeHolder.class).getHome();
            assertEquals("Home", bean.getCity());
            assertEquals(2.0, bean.getLoc().getLng());
            assertEquals(Arrays.asList(5L), bean.getCodes());

            final Map<?, ?> map = (Map<?, ?>) BigQueryExecutor.toMap(fields, row).get("home");
            assertEquals("Home", map.get("city"));
            assertEquals("1.0", ((Map<?, ?>) map.get("loc")).get("lat"));
            assertEquals(Arrays.asList("5"), map.get("codes"));
            final List<Object> values = Arrays.asList("Home", Arrays.asList("1.0", "2.0"), Arrays.asList("5"));

            fixBqStubResult(fields, row);
            assertEquals(map, BigQueryExecutor.toList(mockTableResult, Map[].class).get(0)[0]);
            assertEquals(values, BigQueryExecutor.toList(mockTableResult, List.class).get(0).get(0));
            assertEquals(2.0, executor.queryForSingleValue(FixBqHome.class, "SELECT home FROM t").get().getLoc().getLng());
            assertEquals(map, executor.queryForSingleValue(Map.class, "SELECT home FROM t").get());
            assertEquals(values, executor.queryForSingleValue(List.class, "SELECT home FROM t").get());
            assertEquals(map, BigQueryExecutor.extractData(mockTableResult, Map.class).getColumn("home").get(0));
            assertEquals(Arrays.asList(5L),
                    ((FixBqHome) BigQueryExecutor.extractData(mockTableResult, FixBqHomeHolder.class).getColumn("home").get(0)).getCodes());
        }
    }

    // A record collects its values in a constructor-argument array that PropInfo.setPropValue fills without
    // converting, so every non-String component failed with "argument type mismatch" - a record row target as well as
    // a REPEATED STRUCT -> List<record> property (which the JSON codec used to map when no TIMESTAMP/BYTES sub-field was
    // involved, and which the element-wise mapping must keep working).
    @Test
    public void testRecordTargetsConvertCellTextToComponentTypes() {
        final FieldList fields = verifyVisitFields();
        final FieldValueList row = (FieldValueList) verifyVisit("SF", "94105").getValue();
        final java.time.Instant expected = java.time.Instant.ofEpochSecond(1_718_900_000L, 123_456_000L);

        assertEquals(new VisitRecord("SF", 94105L, expected), BigQueryExecutor.toEntity(fields, row, VisitRecord.class));

        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.iterateAll()).thenReturn(Arrays.asList(row));
        assertEquals(new VisitRecord("SF", 94105L, expected), BigQueryExecutor.toList(mockTableResult, VisitRecord.class).get(0));

        // REPEATED STRUCT -> List<record>, with and without a TIMESTAMP sub-field
        final FieldList holderFields = FieldList.of(verifyRepeatedStruct("visits", fields));
        final RecordHolder holder = BigQueryExecutor.toEntity(holderFields,
                FieldValueList.of(
                        Arrays.asList(FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(verifyVisit("SF", "94105"), verifyVisit("LA", "90001")))),
                        holderFields),
                RecordHolder.class);
        assertEquals(Arrays.asList(new VisitRecord("SF", 94105L, expected), new VisitRecord("LA", 90001L, expected)), holder.getVisits());

        final FieldList plain = FieldList.of(Field.of("city", StandardSQLTypeName.STRING), Field.of("zip", StandardSQLTypeName.INT64));
        final FieldList plainHolderFields = FieldList.of(verifyRepeatedStruct("visits", plain));
        final RecordHolder plainHolder = BigQueryExecutor.toEntity(plainHolderFields, FieldValueList.of(
                Arrays.asList(FieldValue.of(FieldValue.Attribute.REPEATED,
                        Arrays.asList(
                                FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(verifyCell("SF"), verifyCell("94105")), plain))))),
                plainHolderFields), RecordHolder.class);
        assertEquals(Arrays.asList(new VisitRecord("SF", 94105L, null)), plainHolder.getVisits());
    }

    // REPEATED STRUCT -> bean containers: every container kind, empty arrays, NULL sub-fields, and REPEATED STRUCT nested
    // inside a STRUCT / inside another REPEATED STRUCT element all map each element like a STRUCT property (decoded
    // TIMESTAMP sub-fields), not through the JSON codec.
    @Test
    public void testRepeatedStructBeanElementsInEveryContainerAndNesting() {
        final FieldList visitFields = verifyVisitFields();
        final java.time.Instant expected = java.time.Instant.ofEpochSecond(1_718_900_000L, 123_456_000L);
        final FieldValue twoVisits = FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(verifyVisit("SF", "94105"), verifyVisit("LA", null)));
        final FieldValue noVisits = FieldValue.of(FieldValue.Attribute.REPEATED, new ArrayList<>());

        final FieldList containerFields = FieldList.of(verifyRepeatedStruct("visit_set", visitFields), verifyRepeatedStruct("visit_coll", visitFields),
                verifyRepeatedStruct("visits", visitFields), verifyRepeatedStruct("visit_array", visitFields));
        final VisitContainers containers = BigQueryExecutor.toEntity(containerFields,
                FieldValueList.of(Arrays.asList(twoVisits, twoVisits, noVisits, noVisits), containerFields), VisitContainers.class);

        assertEquals(2, containers.getVisitSet().size());
        assertTrue(containers.getVisitSet() instanceof Set);
        assertEquals(2, containers.getVisitColl().size());
        for (final Visit visit : containers.getVisitColl()) {
            assertEquals(expected, visit.getSeenAt());
        }
        assertEquals(0L, new ArrayList<>(containers.getVisitColl()).get(1).getZip()); // NULL INT64 -> primitive default
        assertEquals(0, containers.getVisits().size());
        assertEquals(0, containers.getVisitArray().length);

        // STRUCT<name, visits ARRAY<STRUCT>> -> bean, and ARRAY<STRUCT<name, visits ARRAY<STRUCT>>> -> List<bean>
        final FieldList tripFields = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), verifyRepeatedStruct("visits", visitFields));
        final FieldValue trip = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(verifyCell("t1"), twoVisits), tripFields));
        final FieldList tripHolderFields = FieldList.of(Field.newBuilder("trip", StandardSQLTypeName.STRUCT, tripFields).build(),
                verifyRepeatedStruct("trips", tripFields));
        final TripHolder tripHolder = BigQueryExecutor.toEntity(tripHolderFields,
                FieldValueList.of(Arrays.asList(trip, FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(trip, trip))), tripHolderFields),
                TripHolder.class);

        assertEquals("t1", tripHolder.getTrip().getName());
        assertEquals(expected, tripHolder.getTrip().getVisits().get(0).getSeenAt());
        assertEquals(2, tripHolder.getTrips().size());
        assertEquals("LA", tripHolder.getTrips().get(1).getVisits().get(1).getCity());
        assertEquals(expected, tripHolder.getTrips().get(1).getVisits().get(1).getSeenAt());
    }

    // A REPEATED STRUCT column mapped to a List<Bean>/Bean[] property went through the JSON codec, which handed the
    // element's raw TIMESTAMP (epoch seconds) / BYTES (base64) text to the bean and failed ("Cannot parse
    // \"1718900000.123456\""), while the same STRUCT mapped to a single bean property was decoded. Each element is now
    // mapped like a STRUCT property.
    @Test
    public void testRepeatedStructColumnMapsBeanElementsWithDecodedFields() {
        final FieldList sub = FieldList.of(Field.of("city", StandardSQLTypeName.STRING), Field.of("zip", StandardSQLTypeName.INT64),
                Field.of("seen_at", StandardSQLTypeName.TIMESTAMP), Field.of("blob", StandardSQLTypeName.BYTES));
        final FieldValue element = FieldValue.of(FieldValue.Attribute.RECORD,
                FieldValueList.of(
                        Arrays.asList(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "SF"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "94105"),
                                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1718900000.123456"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "AQID")),
                        sub));
        final FieldValue repeated = FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(element, element));
        final FieldList fields = FieldList.of(Field.newBuilder("visits", StandardSQLTypeName.STRUCT, sub).setMode(Field.Mode.REPEATED).build(),
                Field.newBuilder("visit_array", StandardSQLTypeName.STRUCT, sub).setMode(Field.Mode.REPEATED).build());
        final FieldValueList row = FieldValueList.of(Arrays.asList(repeated, repeated), fields);

        final java.time.Instant expected = java.time.Instant.ofEpochSecond(1_718_900_000L, 123_456_000L);
        final java.util.function.Consumer<VisitHolder> check = holder -> {
            assertEquals(2, holder.getVisits().size());
            assertEquals(2, holder.getVisitArray().length);
            for (final Visit visit : Arrays.asList(holder.getVisits().get(1), holder.getVisitArray()[1])) {
                assertEquals("SF", visit.getCity());
                assertEquals(94105L, visit.getZip());
                assertEquals(expected, visit.getSeenAt());
                assertTrue(Arrays.equals(new byte[] { 1, 2, 3 }, visit.getBlob()));
            }
        };

        check.accept(BigQueryExecutor.toEntity(fields, row, VisitHolder.class));

        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.iterateAll()).thenReturn(Arrays.asList(row));
        check.accept(BigQueryExecutor.toList(mockTableResult, VisitHolder.class).get(0));

        final Dataset ds = BigQueryExecutor.extractData(mockTableResult, VisitHolder.class);
        assertEquals(expected, ((Visit) ((List<?>) ds.getColumn("visits").get(0)).get(0)).getSeenAt());

        // Map rows keep the raw cell values
        assertEquals("1718900000.123456", ((Map<?, ?>) ((List<?>) BigQueryExecutor.toMap(fields, row).get("visits")).get(0)).get("seen_at"));
    }

    // The nested-schema regression on its own (a plain List of records, as hand-built data often is): a REPEATED STRUCT
    // element mapped through toEntity read its nested STRUCT properties with readRow(record), which needs a schema attached
    // to the record, and a record inside a REPEATED value has none. Element beans without TIMESTAMP/BYTES fields mapped
    // through the JSON codec before the elements were mapped through toEntity, so this matches the earlier code.
    @Test
    public void testRepeatedStructElementNestedStructsWithoutAttachedSchema() {
        final FieldList placeFields = FieldList.of(Field.of("city", StandardSQLTypeName.STRING),
                Field.newBuilder("loc", StandardSQLTypeName.STRUCT, fixBqLocFields()).build(),
                Field.newBuilder("loc_map", StandardSQLTypeName.STRUCT, fixBqLocFields()).build(),
                Field.newBuilder("counts", StandardSQLTypeName.STRUCT, Field.of("x", StandardSQLTypeName.INT64)).build());
        final FieldList fields = FieldList.of(verifyRepeatedStruct("places", placeFields));
        final FieldValue places = FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(fixBqRecord(verifyCell("SF"),
                fixBqRecord(verifyCell("37.5"), verifyCell("-122.25")), fixBqRecord(verifyCell("1.5"), verifyCell("2.5")), fixBqRecord(verifyCell("11")))));

        final FixBqPlace place = BigQueryExecutor.toEntity(fields, FieldValueList.of(Arrays.asList(places), fields), FixBqPlaceHolder.class).getPlaces().get(0);

        assertEquals("SF", place.getCity());
        assertEquals(37.5, place.getLoc().getLat());
        assertEquals("1.5", place.getLocMap().get("lat"));
        final Object count = place.getCounts().get("x");
        assertEquals(Long.valueOf(11), count);
    }

    // A Map/Collection property with typed elements of an element bean of a REPEATED STRUCT receives typed values, as it
    // did through the JSON codec before the elements were mapped through toEntity. Matches the earlier code.
    @Test
    public void testRepeatedStructElementTypedContainerPropertiesMatchHead() {
        // without "pair" (STRUCT -> List<Long>), which the JSON codec could not read from an element
        final FieldList all = verifyContainerFields();
        final FieldValueList allRow = verifyContainerRow(all);
        final FieldList sub = FieldList.of(all.get(0), all.get(2), all.get(3));
        final FieldList fields = FieldList.of(verifyRepeatedStruct("items", sub));
        final FieldValue repeated = FieldValue.of(FieldValue.Attribute.REPEATED,
                Arrays.asList(FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(allRow.get(0), allRow.get(2), allRow.get(3)), sub))));

        final TypedContainers item = BigQueryExecutor.toEntity(fields, FieldValueList.of(Arrays.asList(repeated), fields), TypedContainersHolder.class)
                .getItems()
                .get(0);

        final Object count = item.getCounts().get("x");
        final Object nestedCount = item.getNested().get("m").get("x");
        assertEquals(Long.valueOf(11), count);
        assertEquals(Long.valueOf(11), nestedCount);
        assertEquals("11", item.getRaw().get("x")); // Map<String, Object> keeps the cell text
    }

    // Element types that are not beans keep the previous mapping: Map elements receive the raw cell values, and a value
    // type with bean-style accessors (GregorianCalendar) is not populated from same-named sub-fields - it is rejected
    // as before rather than silently mapped to calendars holding the current time.
    @Test
    public void testRepeatedStructNonBeanElementTypesKeepPreviousMapping() {
        final FieldList visitFields = verifyVisitFields();
        final FieldValue visits = FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(verifyVisit("SF", "94105")));
        final FieldList mapFields = FieldList.of(verifyRepeatedStruct("visits", visitFields));

        final MapElementHolder holder = BigQueryExecutor.toEntity(mapFields, FieldValueList.of(Arrays.asList(visits), mapFields), MapElementHolder.class);
        assertEquals("94105", holder.getVisits().get(0).get("zip"));
        assertEquals("1718900000.123456", holder.getVisits().get(0).get("seen_at"));

        final FieldList calendarFields = FieldList.of(verifyRepeatedStruct("calendars", FieldList.of(Field.of("time_in_millis", StandardSQLTypeName.INT64))));
        final FieldValueList calendarRow = FieldValueList.of(Arrays.asList(FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(
                FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(verifyCell("1000")), calendarFields.get(0).getSubFields()))))),
                calendarFields);
        assertThrows(RuntimeException.class, () -> BigQueryExecutor.toEntity(calendarFields, calendarRow, MapElementHolder.class));
    }

    // REPEATED STRUCT -> List<Bean> / Bean[] whose element bean has nested STRUCT properties (bean, Map<String, Object>,
    // Map<String, Long>), a REPEATED property and a STRUCT property holding a REPEATED: none of those records carries a
    // schema, so each is read with the sub-schema of its enclosing column. toEntity, the registered converter, list rows and
    // the bean-class Dataset.
    @Test
    public void testSdkRepeatedStructIntoBeanElementsWithNestedStructs() throws Exception {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), verifyRepeatedStruct("visits", fixBqVisitFields()),
                verifyRepeatedStruct("visit_array", fixBqVisitFields()));
        final FieldValueList row = FieldValueList
                .of(Arrays.asList(verifyCell("5"), fixBqRepeated(fixBqVisit("SF"), fixBqVisit("LA")), fixBqRepeated(fixBqVisit("NY"))), fields);
        final java.time.Instant seenAt = java.time.Instant.ofEpochSecond(1_718_900_000L, 123_456_000L);

        final java.util.function.Consumer<FixBqVisit> checkVisit = visit -> {
            assertEquals(seenAt, visit.getSeenAt());
            assertTrue(Arrays.equals(new byte[] { 1, 2, 3 }, visit.getBlob()));
            assertEquals(37.5, visit.getLoc().getLat());
            assertEquals(-122.25, visit.getLoc().getLng());
            assertEquals("1.5", visit.getLocMap().get("lat")); // Map<String, Object> keeps the cell text
            final Object count = visit.getCounts().get("x");
            assertEquals(Long.valueOf(11), count);
            assertEquals(Arrays.asList(1L, 2L), visit.getCodes());
            assertEquals("s1", visit.getStop().getName());
            assertEquals(Arrays.asList(7L, 8L), visit.getStop().getCodes());
        };
        final java.util.function.Consumer<FixBqVisitHolder> check = holder -> {
            assertEquals(5L, holder.getId());
            assertEquals(2, holder.getVisits().size());
            assertEquals("SF", holder.getVisits().get(0).getCity());
            assertEquals("LA", holder.getVisits().get(1).getCity());
            assertEquals(1, holder.getVisitArray().length);
            assertEquals("NY", holder.getVisitArray()[0].getCity());
            checkVisit.accept(holder.getVisits().get(1));
            checkVisit.accept(holder.getVisitArray()[0]);
        };

        check.accept(BigQueryExecutor.toEntity(fields, row, FixBqVisitHolder.class));
        check.accept(BigQueryExecutor.toEntity(row, FixBqVisitHolder.class)); // top-level schema read off the row
        check.accept(N.convert(row, FixBqVisitHolder.class));

        fixBqStubResult(fields, row);
        check.accept(BigQueryExecutor.toList(mockTableResult, FixBqVisitHolder.class).get(0));

        final Dataset ds = BigQueryExecutor.extractData(mockTableResult, FixBqVisitHolder.class);
        final FixBqVisit fromDataset = (FixBqVisit) ((List<?>) ds.getColumn("visits").get(0)).get(1);
        assertEquals("LA", fromDataset.getCity());
        checkVisit.accept(fromDataset);
        checkVisit.accept(((FixBqVisit[]) ds.getColumn("visit_array").get(0))[0]);
    }

    // A STRUCT cell is a FieldValueList, which IS a List. Since abacus-common 8.1, N.convert returns a source that is
    // already an instance of the target unchanged (skipping the registered readRow converter), so
    // queryForSingleValue/queryForSingleNonNull handed List/Collection targets the raw FieldValue wrappers.
    @Test
    public void testSingleValueStructCellIntoCollectionTargetIsDecoded() throws Exception {
        final FieldList sub = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.STRING));
        final FieldValueList struct = FieldValueList
                .of(Arrays.asList(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "x")), sub);
        final FieldList fields = FieldList.of(Field.newBuilder("s", StandardSQLTypeName.STRUCT, sub).build());
        final FieldValueList row = FieldValueList.of(Arrays.asList(FieldValue.of(FieldValue.Attribute.RECORD, struct)), fields);
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(fields));
        when(result.getTotalRows()).thenReturn(1L);
        when(result.getNumDmlAffectedRows()).thenReturn(null); // a SELECT result (Mockito would answer 0L)
        when(result.getValues()).thenReturn(Arrays.asList(row));
        when(mockBigQuery.query(any(QueryJobConfiguration.class))).thenReturn(result);

        assertEquals(Arrays.asList("1", "x"), executor.queryForSingleValue(List.class, "SELECT s").get());
        assertEquals(Arrays.asList("1", "x"), executor.queryForSingleNonNull(Collection.class, "SELECT s").get());
        // Map targets were never affected: the converter still runs for a non-List target.
        assertEquals("x", ((Map<?, ?>) executor.queryForSingleValue(Map.class, "SELECT s").get()).get("b"));
    }

    // A STRUCT cell mapped to a Map/Collection property with typed elements (Map<String, Long>, List<Long>) is converted
    // to those types on every bean path - a STRUCT property, a row, list rows and the bean-class Dataset - instead of
    // holding the raw cell text, consistently with REPEATED STRUCT elements. Untyped containers keep the cell text.
    @Test
    public void testStructIntoTypedContainerPropertyConvertsElementTypes() {
        final FieldList fields = verifyContainerFields();
        final FieldValueList row = verifyContainerRow(fields);
        final java.util.function.Consumer<TypedContainers> check = item -> {
            final Object count = item.getCounts().get("x");
            final List<Object> pair = new ArrayList<>(item.getPair());
            final Object nestedCount = item.getNested().get("m").get("x");
            assertEquals(Long.valueOf(11), count);
            assertEquals(Arrays.asList(1L, 2L), pair);
            assertEquals(Long.valueOf(11), nestedCount);
            assertEquals("11", item.getRaw().get("x"));
        };

        check.accept(BigQueryExecutor.toEntity(fields, row, TypedContainers.class));

        final FieldList holderFields = FieldList.of(Field.newBuilder("single", StandardSQLTypeName.STRUCT, fields).build());
        check.accept(
                BigQueryExecutor
                        .toEntity(holderFields, FieldValueList.of(Arrays.asList(FieldValue.of(FieldValue.Attribute.RECORD, row)), holderFields),
                                TypedContainersHolder.class)
                        .getSingle());

        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.iterateAll()).thenReturn(Arrays.asList(row));
        check.accept(BigQueryExecutor.toList(mockTableResult, TypedContainers.class).get(0));

        final Dataset ds = BigQueryExecutor.extractData(mockTableResult, TypedContainers.class);
        final Object datasetCount = ((Map<?, ?>) ds.getColumn("counts").get(0)).get("x");
        assertEquals(Long.valueOf(11), datasetCount);
        assertEquals("11", ((Map<?, ?>) ds.getColumn("raw").get(0)).get("x"));
    }

    // Regression: toEntity must unwrap REPEATED columns. FieldValue.getValue() of a REPEATED column
    // returns a List<FieldValue>; the old code stored that list as-is into a List-typed property, so
    // the raw FieldValue wrappers leaked into e.g. a List<String> property (heap pollution surfacing
    // as ClassCastException at the call site). The fixed path mirrors the toMap unwrapping.
    @Test
    public void testToEntity_UnwrapsRepeatedFieldValues() {
        final Field idField = Field.of("id", StandardSQLTypeName.INT64);
        final Field tagsField = Field.newBuilder("tags", StandardSQLTypeName.STRING).setMode(Field.Mode.REPEATED).build();
        final FieldList fields = FieldList.of(idField, tagsField);
        final FieldValueList row = FieldValueList.of(
                Arrays.asList(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "7"),
                        FieldValue.of(FieldValue.Attribute.REPEATED,
                                Arrays.asList(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "a"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "b")))),
                fields);

        final TestEntityWithTags entity = BigQueryExecutor.toEntity(fields, row, TestEntityWithTags.class);

        assertEquals(7, entity.getId());
        assertEquals(Arrays.asList("a", "b"), entity.getTags());
        assertTrue(entity.getTags().get(0) instanceof String, "REPEATED elements must be plain values, not FieldValue wrappers");
    }

    @Test
    public void testToMap_UnwrapsRepeatedFieldValues() {
        final Field repeated = Field.newBuilder("tags", StandardSQLTypeName.STRING).setMode(Field.Mode.REPEATED).build();
        final FieldList fields = FieldList.of(repeated);
        final FieldValueList row = FieldValueList.of(Arrays.asList(FieldValue.of(FieldValue.Attribute.REPEATED,
                Arrays.asList(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "a"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "b")))), fields);

        final Map<String, Object> map = BigQueryExecutor.toMap(fields, row, com.landawn.abacus.util.IntFunctions.ofLinkedHashMap());

        assertEquals(Arrays.asList("a", "b"), map.get("tags"));
    }

    // A REPEATED TIMESTAMP / BYTES cell holds epoch-seconds / base64 text per element; a typed array row whose component
    // is itself an array (Instant[][], byte[][][]) must decode each element by schema instead of handing the raw text
    // to N.convert (DateTimeParseException / NumberFormatException).
    @Test
    public void testTypedArrayRowTargetDecodesRepeatedTimestampAndBytesElements() {
        final Field tsField = Field.newBuilder("ts", StandardSQLTypeName.TIMESTAMP).setMode(Field.Mode.REPEATED).build();
        final FieldValueList tsRow = FieldValueList.of(Arrays.asList(FieldValue.of(FieldValue.Attribute.REPEATED, Arrays
                .asList(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1718900000.123456"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1718900001")))),
                FieldList.of(tsField));
        when(mockTableResult.getSchema()).thenReturn(Schema.of(tsField));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.iterateAll()).thenReturn(Arrays.asList(tsRow));

        final java.time.Instant[] expected = { java.time.Instant.ofEpochSecond(1_718_900_000L, 123_456_000L), java.time.Instant.ofEpochSecond(1_718_900_001L) };
        assertTrue(Arrays.equals(expected, N.convert(tsRow, java.time.Instant[][].class)[0]));
        assertTrue(Arrays.equals(expected, BigQueryExecutor.toList(mockTableResult, java.time.Instant[][].class).get(0)[0]));

        final Field bytesField = Field.newBuilder("b", StandardSQLTypeName.BYTES).setMode(Field.Mode.REPEATED).build();
        final FieldValueList bytesRow = FieldValueList.of(
                Arrays.asList(FieldValue.of(FieldValue.Attribute.REPEATED,
                        Arrays.asList(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "AQID"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "BAU=")))),
                FieldList.of(bytesField));
        final byte[][] binary = N.convert(bytesRow, byte[][][].class)[0];
        assertTrue(Arrays.equals(new byte[] { 1, 2, 3 }, binary[0]));
        assertTrue(Arrays.equals(new byte[] { 4, 5 }, binary[1]));

        // Object[] rows still keep the raw repeated values as a List
        assertEquals(Arrays.asList("AQID", "BAU="), N.convert(bytesRow, Object[].class)[0]);
    }

    // Updates and deletes

    @Test
    public void testRepeatedBinaryAndTimestampDatasetColumnsKeepTypedElements() {
        final FieldList fields = repeatedBinaryTimestampFields();
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(1L);
        when(mockTableResult.iterateAll()).thenReturn(List.of(repeatedBinaryTimestampRow(fields)));

        final Dataset result = BigQueryExecutor.extractData(mockTableResult, RepeatedBinaryTimestampEntity.class);

        final List<?> bytes = (List<?>) result.getColumn("data").get(0);
        assertTrue(Arrays.equals(new byte[] { 1, 2, 3 }, (byte[]) bytes.get(0)));
        final List<?> times = (List<?>) result.getColumn("timestamps").get(0);
        assertEquals(java.time.Instant.ofEpochSecond(1_718_900_000L, 123_456_000L), ((java.sql.Timestamp) times.get(0)).toInstant());
        assertEquals(java.time.Instant.ofEpochSecond(-1, 999_999_000), ((java.time.Instant[]) result.getColumn("instants").get(0))[1]);
    }

    // Queries and results

    @Test
    public void testRepeatedBinaryAndTimestampEmptyAndNullValuesRemainDistinct() {
        final FieldList fields = repeatedBinaryTimestampFields();
        final FieldValue empty = FieldValue.of(FieldValue.Attribute.REPEATED, List.of());
        final FieldValue nil = FieldValue.of(FieldValue.Attribute.PRIMITIVE, null);
        final FieldValue binary = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(nil, FieldValue.of(FieldValue.Attribute.PRIMITIVE, "")));
        final FieldValue times = FieldValue.of(FieldValue.Attribute.REPEATED, List.of(nil, FieldValue.of(FieldValue.Attribute.PRIMITIVE, "0")));
        final FieldValueList row = FieldValueList.of(List.of(binary, binary, times, times, empty), fields);
        final RepeatedBinaryTimestampEntity result = BigQueryExecutor.toEntity(fields, row, RepeatedBinaryTimestampEntity.class);

        assertNull(result.getData().get(0));
        assertEquals(0, result.getData().get(1).length);
        assertNull(result.getBuffers().get(0));
        assertEquals(0, result.getBuffers().get(1).remaining());
        assertNull(result.getTimestamps().get(0));
        assertEquals(java.time.Instant.EPOCH, result.getTimestamps().get(1).toInstant());
        assertNull(result.getInstants()[0]);
        assertEquals(java.time.Instant.EPOCH, result.getInstants()[1]);
        assertTrue(result.getLabels().isEmpty());

        final RepeatedBinaryTimestampEntity emptyResult = BigQueryExecutor.toEntity(fields,
                FieldValueList.of(List.of(empty, empty, empty, empty, empty), fields), RepeatedBinaryTimestampEntity.class);
        assertTrue(emptyResult.getData().isEmpty());
        assertTrue(emptyResult.getBuffers().isEmpty());
        assertTrue(emptyResult.getTimestamps().isEmpty());
        assertEquals(0, emptyResult.getInstants().length);
    }

    // Regression of the REPEATED dispatch fix: a REPEATED cell read into an explicitly requested FieldValueList was unwrapped
    // and then rebuilt through N.convert, which failed with "No default constructor found in class: ...FieldValueList". The
    // raw payload is returned as is - for queryForSingleValue, queryForSingleNonNull and the element of a FieldValueList[]
    // array row - like a FieldValueList-typed bean property; other targets still get the unwrapped elements. (A FieldValueList
    // ROW type, toList(result, FieldValueList.class), goes through the collection-row path and is not supported.)
    @Test
    public void testSdkRepeatedColumnReadIntoFieldValueListKeepsRawPayload() throws Exception {
        final FieldList tagsField = FieldList.of(fixBqRepeatedField("tags", StandardSQLTypeName.STRING));
        final FieldValue tags = fixBqRepeated(verifyCell("a"), verifyCell("b"));
        fixBqStubResult(tagsField, FieldValueList.of(Arrays.asList(tags), tagsField));

        assertSame(tags.getValue(), executor.queryForSingleValue(FieldValueList.class, "SELECT tags FROM t").get());
        assertSame(tags.getValue(), executor.queryForSingleNonNull(FieldValueList.class, "SELECT tags FROM t").get());
        assertSame(tags.getValue(), BigQueryExecutor.toList(mockTableResult, FieldValueList[].class).get(0)[0]);
        assertEquals(Arrays.asList("a", "b"), executor.queryForSingleValue(List.class, "SELECT tags FROM t").get());

        final FieldList visitsField = FieldList.of(verifyRepeatedStruct("visits", fixBqVisitFields()));
        final FieldValue visits = fixBqRepeated(fixBqVisit("SF"));
        fixBqStubResult(visitsField, FieldValueList.of(Arrays.asList(visits), visitsField));

        assertSame(visits.getValue(), executor.queryForSingleValue(FieldValueList.class, "SELECT visits FROM t").get());
        assertSame(visits.getValue(), executor.queryForSingleNonNull(FieldValueList.class, "SELECT visits FROM t").get());
        assertEquals("SF", ((Map<?, ?>) executor.queryForSingleValue(List.class, "SELECT visits FROM t").get().get(0)).get("city"));
    }

    // REPEATED and REPEATED STRUCT columns in Map rows (toMap, list(Map), Dataset of Maps / raw values), List rows and
    // Object[] rows: the element values are unwrapped, STRUCT elements as Maps with their nested STRUCT and REPEATED values.
    @Test
    public void testSdkRepeatedColumnsInMapListAndObjectArrayRows() throws Exception {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.INT64), fixBqRepeatedField("tags", StandardSQLTypeName.STRING),
                verifyRepeatedStruct("visits", fixBqVisitFields()));
        final FieldValueList row = FieldValueList
                .of(Arrays.asList(verifyCell("5"), fixBqRepeated(verifyCell("a"), verifyCell("b")), fixBqRepeated(fixBqVisit("SF"))), fields);

        final Map<String, Object> map = BigQueryExecutor.toMap(fields, row);
        assertEquals("5", map.get("id"));
        assertEquals(Arrays.asList("a", "b"), map.get("tags"));
        final Map<?, ?> visit = (Map<?, ?>) ((List<?>) map.get("visits")).get(0);
        assertEquals("SF", visit.get("city"));
        assertEquals("1718900000.123456", visit.get("seen_at")); // Map rows keep the raw cell text
        assertEquals("37.5", ((Map<?, ?>) visit.get("loc")).get("lat"));
        assertEquals(Arrays.asList("1", "2"), visit.get("codes"));
        assertEquals(Arrays.asList("7", "8"), ((Map<?, ?>) visit.get("stop")).get("codes"));

        assertEquals(map, BigQueryExecutor.toMap(row)); // top-level schema read off the row
        assertEquals(map, N.convert(row, Map.class));

        fixBqStubResult(fields, row);
        assertEquals(map, BigQueryExecutor.toList(mockTableResult, Map.class).get(0));
        assertEquals(Arrays.asList("5", map.get("tags"), map.get("visits")), BigQueryExecutor.toList(mockTableResult, List.class).get(0));
        assertEquals(Arrays.asList("5", map.get("tags"), map.get("visits")), Arrays.asList(BigQueryExecutor.toList(mockTableResult, Object[].class).get(0)));

        for (final Class<?> datasetClass : Arrays.<Class<?>> asList(Map.class, null)) {
            final Dataset ds = BigQueryExecutor.extractData(mockTableResult, datasetClass);
            assertEquals(map.get("tags"), ds.getColumn("tags").get(0));
            assertEquals(map.get("visits"), ds.getColumn("visits").get(0));
        }
    }

    // Additional contracts

    @Test
    public void testRepeatedBinaryAndTimestampSequentialValuesUseLinearTraversal() {
        // Count linked-list traversal work instead of using a timing-sensitive performance assertion.
        final long[] traversedNodes = { 0 };
        final List<FieldValue> values = new java.util.LinkedList<>() {
            @Override
            public FieldValue get(final int index) {
                traversedNodes[0] += Math.min(index, size() - index - 1) + 1L;
                return super.get(index);
            }

            @Override
            public java.util.ListIterator<FieldValue> listIterator(final int index) {
                final java.util.ListIterator<FieldValue> iterator = super.listIterator(index);
                return new java.util.ListIterator<>() {
                    @Override
                    public boolean hasNext() {
                        return iterator.hasNext();
                    }

                    @Override
                    public FieldValue next() {
                        traversedNodes[0]++;
                        return iterator.next();
                    }

                    @Override
                    public boolean hasPrevious() {
                        return iterator.hasPrevious();
                    }

                    @Override
                    public FieldValue previous() {
                        traversedNodes[0]++;
                        return iterator.previous();
                    }

                    @Override
                    public int nextIndex() {
                        return iterator.nextIndex();
                    }

                    @Override
                    public int previousIndex() {
                        return iterator.previousIndex();
                    }

                    @Override
                    public void remove() {
                        iterator.remove();
                    }

                    @Override
                    public void set(final FieldValue value) {
                        iterator.set(value);
                    }

                    @Override
                    public void add(final FieldValue value) {
                        iterator.add(value);
                    }
                };
            }
        };
        for (int i = 0; i < 128; i++) {
            values.add(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "AQID"));
        }
        final FieldList fields = FieldList.of(Field.newBuilder("data", StandardSQLTypeName.BYTES).setMode(Field.Mode.REPEATED).build());
        final FieldValueList row = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, values)), fields);

        final RepeatedBinaryTimestampEntity result = BigQueryExecutor.toEntity(fields, row, RepeatedBinaryTimestampEntity.class);

        assertEquals(values.size(), result.getData().size());
        result.getData().forEach(bytes -> assertTrue(Arrays.equals(new byte[] { 1, 2, 3 }, bytes)));
        assertTrue(traversedNodes[0] <= values.size() * 2L, "Repeated values must be traversed in linear work");
    }

    @Test
    public void testRepeatedBinaryAndTimestampValuesMapAcrossEveryResultRow() {
        final FieldList fields = repeatedBinaryTimestampFields();
        final FieldValueList row = repeatedBinaryTimestampRow(fields);
        when(mockTableResult.getSchema()).thenReturn(Schema.of(fields));
        when(mockTableResult.getTotalRows()).thenReturn(2L);
        when(mockTableResult.iterateAll()).thenReturn(List.of(row, row));

        final List<RepeatedBinaryTimestampEntity> result = BigQueryExecutor.toList(mockTableResult, RepeatedBinaryTimestampEntity.class);

        assertEquals(2, result.size());
        result.forEach(BigQueryStructuredMappingTest::assertRepeatedBinaryTimestampEntity);
    }

    @Test
    public void testRepeatedBinaryAndTimestampValuesMapToTypedBeanProperties() {
        final FieldList fields = repeatedBinaryTimestampFields();
        final FieldValueList row = repeatedBinaryTimestampRow(fields);

        assertRepeatedBinaryTimestampEntity(BigQueryExecutor.toEntity(fields, row, RepeatedBinaryTimestampEntity.class));
        // Raw mappings keep the wire values rather than applying bean-specific element conversion.
        assertEquals(List.of("AQID", "BAU="), BigQueryExecutor.toMap(fields, row).get("data"));
    }

    // A REPEATED column read as a single value - queryForSingleValue / queryForSingleNonNull and single-column scalar rows -
    // yields its unwrapped (and, for a typed array, decoded) element values.
    @Test
    public void testSdkRepeatedColumnSingleValueReads() throws Exception {
        final FieldList tagsField = FieldList.of(fixBqRepeatedField("tags", StandardSQLTypeName.STRING));
        fixBqStubResult(tagsField, FieldValueList.of(Arrays.asList(fixBqRepeated(verifyCell("a"), verifyCell("b"))), tagsField));

        assertEquals(Arrays.asList("a", "b"), executor.queryForSingleValue(List.class, "SELECT tags FROM t").get());
        assertEquals(Set.of("a", "b"), executor.queryForSingleValue(Set.class, "SELECT tags FROM t").get());
        assertTrue(Arrays.equals(new String[] { "a", "b" }, executor.queryForSingleValue(String[].class, "SELECT tags FROM t").get()));
        assertEquals(Arrays.asList("a", "b"), executor.queryForSingleNonNull(List.class, "SELECT tags FROM t").get());
        assertEquals(Arrays.asList("a", "b"), executor.queryForSingleValue(Object.class, "SELECT tags FROM t").get());
        assertEquals(Arrays.asList("a", "b"), BigQueryExecutor.toList(mockTableResult, Object.class).get(0)); // scalar row mapper

        final FieldList timesField = FieldList.of(fixBqRepeatedField("times", StandardSQLTypeName.TIMESTAMP));
        fixBqStubResult(timesField, FieldValueList.of(Arrays.asList(fixBqRepeated(verifyCell("1718900000.123456"))), timesField));
        assertTrue(Arrays.equals(new java.time.Instant[] { java.time.Instant.ofEpochSecond(1_718_900_000L, 123_456_000L) },
                executor.queryForSingleValue(java.time.Instant[].class, "SELECT times FROM t").get()));

        final FieldList blobsField = FieldList.of(fixBqRepeatedField("blobs", StandardSQLTypeName.BYTES));
        fixBqStubResult(blobsField, FieldValueList.of(Arrays.asList(fixBqRepeated(verifyCell("AQID"))), blobsField));
        assertTrue(Arrays.equals(new byte[] { 1, 2, 3 }, executor.queryForSingleValue(byte[][].class, "SELECT blobs FROM t").get()[0]));

        final FieldList visitsField = FieldList.of(verifyRepeatedStruct("visits", fixBqVisitFields()));
        fixBqStubResult(visitsField, FieldValueList.of(Arrays.asList(fixBqRepeated(fixBqVisit("SF"))), visitsField));
        final Map<?, ?> visit = (Map<?, ?>) executor.queryForSingleValue(List.class, "SELECT visits FROM t").get().get(0);
        assertEquals("SF", visit.get("city"));
        assertEquals("-122.25", ((Map<?, ?>) visit.get("loc")).get("lng"));
        assertEquals(Arrays.asList("7", "8"), ((Map<?, ?>) visit.get("stop")).get("codes"));
    }

    // REPEATED columns read into typed-array rows (each cell decoded and converted to the component type), Object[] rows and
    // List rows (the unwrapped element values).
    @Test
    public void testSdkRepeatedColumnsIntoTypedArrayAndCollectionRows() throws Exception {
        final java.time.Instant seenAt = java.time.Instant.ofEpochSecond(1_718_900_000L, 123_456_000L);

        final FieldList timesField = FieldList.of(fixBqRepeatedField("times", StandardSQLTypeName.TIMESTAMP));
        final FieldValueList timesRow = FieldValueList.of(Arrays.asList(fixBqRepeated(verifyCell("1718900000.123456"))), timesField);
        fixBqStubResult(timesField, timesRow);
        assertTrue(Arrays.equals(new java.time.Instant[] { seenAt }, BigQueryExecutor.toList(mockTableResult, java.time.Instant[][].class).get(0)[0]));
        assertEquals(Arrays.asList("1718900000.123456"), BigQueryExecutor.toList(mockTableResult, Object[].class).get(0)[0]);
        assertEquals(Arrays.asList(Arrays.asList("1718900000.123456")), BigQueryExecutor.toList(mockTableResult, List.class).get(0));
        assertTrue(Arrays.equals(new java.time.Instant[] { seenAt }, N.convert(timesRow, java.time.Instant[][].class)[0]));

        final FieldList blobsField = FieldList.of(fixBqRepeatedField("blobs", StandardSQLTypeName.BYTES));
        fixBqStubResult(blobsField, FieldValueList.of(Arrays.asList(fixBqRepeated(verifyCell("AQID"))), blobsField));
        assertTrue(Arrays.equals(new byte[] { 1, 2, 3 }, BigQueryExecutor.toList(mockTableResult, byte[][][].class).get(0)[0][0]));

        final FieldList slotsField = FieldList.of(fixBqRepeatedField("slots", StandardSQLTypeName.TIME));
        fixBqStubResult(slotsField, FieldValueList.of(Arrays.asList(fixBqRepeated(verifyCell("16:13:20.123"))), slotsField));
        assertEquals(java.sql.Time.valueOf(java.time.LocalTime.of(16, 13, 20)).getTime() + 123,
                BigQueryExecutor.toList(mockTableResult, java.sql.Time[][].class).get(0)[0][0].getTime());

        final FieldList numsField = FieldList.of(fixBqRepeatedField("nums", StandardSQLTypeName.INT64));
        fixBqStubResult(numsField, FieldValueList.of(Arrays.asList(fixBqRepeated(verifyCell("1"), verifyCell("2"))), numsField));
        assertTrue(Arrays.equals(new Long[] { 1L, 2L }, BigQueryExecutor.toList(mockTableResult, Long[][].class).get(0)[0]));
        assertTrue(Arrays.equals(new String[] { "1", "2" }, BigQueryExecutor.toList(mockTableResult, String[][].class).get(0)[0]));
        assertEquals(Arrays.asList(Arrays.asList("1", "2")), executor.stream(List.class, "SELECT nums FROM t").toList().get(0));
    }

    // REPEATED STRING / INT64 / TIMESTAMP / BYTES / TIME columns into List, Set and array bean properties (TIMESTAMP, BYTES
    // and TIME elements decoded) on the toEntity, list-row and bean-Dataset paths.
    @Test
    public void testSdkRepeatedPrimitiveColumnsIntoBeanProperties() throws Exception {
        final FieldList fields = FieldList.of(fixBqRepeatedField("tags", StandardSQLTypeName.STRING),
                fixBqRepeatedField("tag_array", StandardSQLTypeName.STRING), fixBqRepeatedField("nums", StandardSQLTypeName.INT64),
                fixBqRepeatedField("num_array", StandardSQLTypeName.INT64), fixBqRepeatedField("times", StandardSQLTypeName.TIMESTAMP),
                fixBqRepeatedField("time_array", StandardSQLTypeName.TIMESTAMP), fixBqRepeatedField("blobs", StandardSQLTypeName.BYTES),
                fixBqRepeatedField("slots", StandardSQLTypeName.TIME));
        final FieldValue tags = fixBqRepeated(verifyCell("a"), verifyCell("b"));
        final FieldValue nums = fixBqRepeated(verifyCell("1"), verifyCell("2"));
        final FieldValue times = fixBqRepeated(verifyCell("1718900000.123456"));
        final FieldValueList row = FieldValueList.of(Arrays.asList(tags, tags, nums, nums, times, times, fixBqRepeated(verifyCell("AQID")),
                fixBqRepeated(verifyCell("16:13:20.123"), verifyCell("00:00:00"))), fields);
        final java.time.Instant seenAt = java.time.Instant.ofEpochSecond(1_718_900_000L, 123_456_000L);
        final long slotMillis = java.sql.Time.valueOf(java.time.LocalTime.of(16, 13, 20)).getTime() + 123;

        final java.util.function.Consumer<FixBqPrimitives> check = bean -> {
            assertEquals(Arrays.asList("a", "b"), bean.getTags());
            assertTrue(Arrays.equals(new String[] { "a", "b" }, bean.getTagArray()));
            assertEquals(Set.of(1L, 2L), bean.getNums());
            assertTrue(Arrays.equals(new Long[] { 1L, 2L }, bean.getNumArray()));
            assertEquals(Arrays.asList(seenAt), bean.getTimes());
            assertTrue(Arrays.equals(new java.time.Instant[] { seenAt }, bean.getTimeArray()));
            assertTrue(Arrays.equals(new byte[] { 1, 2, 3 }, bean.getBlobs().get(0)));
            assertEquals(Set.of(new java.sql.Time(slotMillis), java.sql.Time.valueOf(java.time.LocalTime.MIDNIGHT)), bean.getSlots());
        };

        check.accept(BigQueryExecutor.toEntity(fields, row, FixBqPrimitives.class));
        check.accept(N.convert(row, FixBqPrimitives.class));

        fixBqStubResult(fields, row);
        check.accept(BigQueryExecutor.toList(mockTableResult, FixBqPrimitives.class).get(0));

        final Dataset ds = BigQueryExecutor.extractData(mockTableResult, FixBqPrimitives.class);
        assertEquals(Arrays.asList(seenAt), ds.getColumn("times").get(0));
        assertTrue(Arrays.equals(new Long[] { 1L, 2L }, (Long[]) ds.getColumn("num_array").get(0)));
        assertTrue(Arrays.equals(new byte[] { 1, 2, 3 }, (byte[]) ((List<?>) ds.getColumn("blobs").get(0)).get(0)));
    }

    private static FieldList repeatedBinaryTimestampFields() {
        return FieldList.of(Field.newBuilder("data", StandardSQLTypeName.BYTES).setMode(Field.Mode.REPEATED).build(),
                Field.newBuilder("buffers", StandardSQLTypeName.BYTES).setMode(Field.Mode.REPEATED).build(),
                Field.newBuilder("timestamps", StandardSQLTypeName.TIMESTAMP).setMode(Field.Mode.REPEATED).build(),
                Field.newBuilder("instants", StandardSQLTypeName.TIMESTAMP).setMode(Field.Mode.REPEATED).build(),
                Field.newBuilder("labels", StandardSQLTypeName.BYTES).setMode(Field.Mode.REPEATED).build());
    }

    private static FieldValueList repeatedBinaryTimestampRow(final FieldList fields) {
        final FieldValue bytes = FieldValue.of(FieldValue.Attribute.REPEATED,
                List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "AQID"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "BAU=")));
        final FieldValue times = FieldValue.of(FieldValue.Attribute.REPEATED,
                List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, "1718900000.123456"), FieldValue.of(FieldValue.Attribute.PRIMITIVE, "-0.000001")));
        return FieldValueList.of(List.of(bytes, bytes, times, times, bytes), fields);
    }

    private static void assertRepeatedBinaryTimestampEntity(final RepeatedBinaryTimestampEntity entity) {
        assertTrue(Arrays.equals(new byte[] { 1, 2, 3 }, entity.getData().get(0)));
        assertTrue(Arrays.equals(new byte[] { 4, 5 }, entity.getData().get(1)));
        assertEquals(java.nio.ByteBuffer.wrap(new byte[] { 1, 2, 3 }), entity.getBuffers().get(0));
        final java.time.Instant expected = java.time.Instant.ofEpochSecond(1_718_900_000L, 123_456_000L);
        assertEquals(expected, entity.getTimestamps().get(0).toInstant());
        assertEquals(expected, entity.getInstants()[0]);
        assertEquals(java.time.Instant.ofEpochSecond(-1, 999_999_000), entity.getTimestamps().get(1).toInstant());
        assertEquals(List.of("AQID", "BAU="), entity.getLabels());
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // @Entity map codecs & structured JSON records
    // ---------------------------------------------------------------------------------------------------------------------

    private static final FieldList TEXT_FIELD = fixBq2ValueFields(StandardSQLTypeName.STRING);
    private static final FieldList DETAILS_FIELD = FieldList.of(fixBq2Struct("value", FieldList.of(Field.of("key", StandardSQLTypeName.STRING))));
    private static final long EXACT_INT = 9_007_199_254_740_993L;
    private static final String COUNTS_CODEC = "JSON<com.landawn.abacus.da.gcp.BigQueryStructuredMappingTest$Counts>";
    private static final FieldList POINT_FIELDS = FieldList.of(Field.of("x", StandardSQLTypeName.STRING), Field.of("y", StandardSQLTypeName.INT64));
    private static final FieldList PLAN_ITEM_FIELDS = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("qty", StandardSQLTypeName.INT64));
    private static final FieldList PLAN_CUSTOMER_FIELDS = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("age", StandardSQLTypeName.INT64),
            verifyRepeatedStruct("items", PLAN_ITEM_FIELDS));
    private static final FieldList PLAN_ORDER_FIELDS = FieldList.of(Field.of("id", StandardSQLTypeName.STRING), fixBq2Struct("customer", PLAN_CUSTOMER_FIELDS),
            fixBq2Struct("box", fixBq2ValueFields(StandardSQLTypeName.INT64)), verifyRepeatedStruct("items", PLAN_ITEM_FIELDS));

    @Test
    public void singleFieldStructRetainsBothOptionalLayersAroundItsValue() {
        final FieldList fields = FieldList.of(fixBq2Struct("value", DETAILS_FIELD));
        final FieldValue inner = fixBqRecord(verifyCell("abc"));
        final NestedWrapped actual = BigQueryExecutor.toEntity(fields, singleCellRow(fixBqRecord(inner)), NestedWrapped.class);
        assertEquals(Optional.of(Optional.of("abc")), actual.value()[0]);
    }

    @Test
    public void annotatedMapsReadJsonEntriesInOrderWithTheirDeclaredValueTypes() {
        final FieldValueList data = singleCellRow(verifyCell("  {\"b\":{\"a\":9007199254740993},\"missing\":null,\"a\":{}}  "));
        final Groups groups = BigQueryExecutor.toEntity(TEXT_FIELD, data, Grouped.class).value();
        assertEquals(List.of("b", "missing", "a"), List.copyOf(groups.keySet()));
        assertEquals(EXACT_INT, groups.get("b").get("a"));
        assertNull(groups.get("missing"));
        assertEquals(Map.of(), groups.get("a"));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(TEXT_FIELD, singleCellRow(verifyCell("[1]")), Grouped.class));
    }

    @Test
    public void annotatedMapsDistinguishMissingValuesFromEmptyObjects() {
        for (final String text : List.of("  ", " null ")) {
            assertNull(BigQueryExecutor.toEntity(TEXT_FIELD, singleCellRow(verifyCell(text)), Totals.class).value());
            assertEquals(Optional.empty(), BigQueryExecutor.toEntity(TEXT_FIELD, singleCellRow(verifyCell(text)), WrappedCounts.class).value());
        }
        assertEquals(Optional.of(Map.of()), BigQueryExecutor.toEntity(TEXT_FIELD, singleCellRow(verifyCell("{}")), WrappedCounts.class).value());
        assertEquals(Map.of("n", EXACT_INT),
                BigQueryExecutor.toEntity(TEXT_FIELD, singleCellRow(verifyCell("{\"n\":9007199254740993}")), Totals.class).value());
    }

    @Test
    public void wrappedEntriesAndUntypedMapsReadStructValues() {
        final FieldValueList cell = singleCellRow(fixBqRecord(verifyCell("{\"n\":7}")));
        assertEquals(Optional.of(Map.of("n", 7L)), BigQueryExecutor.toEntity(DETAILS_FIELD, cell, NestedCounts.class).value()[0]);
        assertEquals(Optional.empty(), BigQueryExecutor.toEntity(DETAILS_FIELD, singleCellRow(fixBqRecord(verifyCell("null"))), NestedCounts.class).value()[0]);
        assertEquals(Map.of("key", "{\"n\":7}"), BigQueryExecutor.toEntity(DETAILS_FIELD, cell, UntypedAttributes.class).value());
    }

    @Test
    public void encodedRowsCanSkipUnmappedFieldsAndKeepTheRemainingPositions() {
        final FieldList fields = FieldList
                .of(verifyRepeatedStruct("value", FieldList.of(Field.of("other", StandardSQLTypeName.STRING), Field.of("key", StandardSQLTypeName.STRING))));
        final FieldValueList encoded = singleCellRow(fixBqRepeated(verifyCell("{\"key\":\"first\"}"), verifyCell("{\"key\":\"second\"}")));
        assertEquals(List.of(new OnlyKey("first"), new OnlyKey("second")), BigQueryExecutor.toEntity(fields, encoded, SelectedKeys.class).value());
        final FieldValueList positions = singleCellRow(FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList("[\"a\",\"b\"]", new int[] { 1, 2 })));
        assertEquals(List.of(List.of("a", "b"), List.of("1", "2")), BigQueryExecutor.toEntity(fields, positions, PositionalStructs.class).value());
        final FieldValueList nativeRow = singleCellRow(fixBqRepeated(fixBqRecord(verifyCell("one"), verifyCell("two"))));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, nativeRow, IterableStrings.class));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Non-Collection Iterable rejection for STRUCT and REPEATED STRUCT targets
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void structIntoNonCollectionIterableIsRejectedExplicitly() throws Exception {
        for (final FieldList subFields : List.of(POINT_FIELDS, FieldList.of(Field.of("x", StandardSQLTypeName.STRING)))) {
            final String label = subFields.size() + " field(s)";
            final FieldList fields = FieldList.of(Field.of("point", StandardSQLTypeName.STRUCT, subFields));
            final FieldValue struct = subFields.size() == 2 ? fixBqRecord(verifyCell("a"), verifyCell("1")) : fixBqRecord(verifyCell("a"));
            final FieldValueList row = FieldValueList.of(List.of(struct), fields);
            final TableResult result = tableResult(fields, List.of(row));
            final BigQueryExecutor exec = executorReturning(result);

            assertIterableRejected(() -> exec.queryForSingleValue(Iterable.class, "SELECT point FROM t"), label);
            assertIterableRejected(() -> BigQueryExecutor.toList(result, Iterable.class), label);
            assertIterableRejected(() -> exec.stream(Iterable.class, "SELECT point FROM t").toList(), label);
            assertIterableRejected(() -> BigQueryExecutor.toEntity(fields, row, IterableHolder.class), label);
            assertIterableRejected(() -> BigQueryExecutor.toEntity(fields, row, LongIterableHolder.class), label);

            final List<Object> expected = subFields.size() == 2 ? List.of("a", "1") : List.of("a");
            assertEquals(expected, exec.queryForSingleValue(List.class, "SELECT point FROM t").orElseThrow(), label);
            assertEquals(expected, BigQueryExecutor.toEntity(fields, row, ListHolder.class).getPoint(), label);
            assertSame(struct.getValue(), exec.queryForSingleValue(Object.class, "SELECT point FROM t").orElseThrow(), label);
            final IterablePoint point = exec.queryForSingleValue(IterablePoint.class, "SELECT point FROM t").orElseThrow();
            assertEquals("a", point.getX(), label);
            assertInstanceOf(IterablePoint.class, BigQueryExecutor.toEntity(fields, row, IterablePointHolder.class).getPoint(), label);
        }
    }

    @Test
    public void structColumnOfIterableArrayRowIsRejectedExplicitly() throws Exception {
        for (final FieldList subFields : List.of(POINT_FIELDS, FieldList.of(Field.of("x", StandardSQLTypeName.STRING)))) {
            final String label = subFields.size() + " field(s)";
            final FieldList fields = FieldList.of(Field.of("point", StandardSQLTypeName.STRUCT, subFields));
            final FieldValue struct = subFields.size() == 2 ? fixBqRecord(verifyCell("a"), verifyCell("1")) : fixBqRecord(verifyCell("a"));
            final TableResult result = tableResult(fields, List.of(FieldValueList.of(List.of(struct), fields)));
            final BigQueryExecutor exec = executorReturning(result);

            assertIterableRejected(() -> BigQueryExecutor.toList(result, Iterable[].class), label);
            assertIterableRejected(() -> exec.stream(Iterable[].class, "SELECT point FROM t").toList(), label);

            for (final Class<?> component : List.of(Path.class, ListMultimap.class)) {
                final Class<?> arrayClass = java.lang.reflect.Array.newInstance(component, 0).getClass();
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(result, arrayClass), label);
                assertEquals("A STRUCT value of field 'point' cannot be read into the Iterable type " + component.getCanonicalName()
                        + "; use a Collection (e.g. List), Map, array, bean, Object or FieldValueList type instead", e.getMessage(), label);
            }

            final List<Object> expected = subFields.size() == 2 ? List.of("a", "1") : List.of("a");
            assertEquals(expected, List.of((Object[]) BigQueryExecutor.toList(result, Object[].class).get(0)[0]), label);
            assertEquals(expected, BigQueryExecutor.toList(result, List[].class).get(0)[0], label);
            assertSame(struct.getValue(), BigQueryExecutor.toList(result, FieldValueList[].class).get(0)[0], label);
        }
    }

    @Test
    public void repeatedStructIntoIterableElementTypeIsRejectedExplicitly() throws Exception {
        final FieldList fields = FieldList.of(verifyRepeatedStruct("point", POINT_FIELDS), verifyRepeatedStruct("lists", POINT_FIELDS),
                verifyRepeatedStruct("maps", POINT_FIELDS), verifyRepeatedStruct("objects", POINT_FIELDS));
        final FieldValue value = fixBqRepeated(fixBqRecord(verifyCell("a"), verifyCell("1")));
        final FieldValueList row = FieldValueList.of(List.of(value, value, value, value), fields);

        assertIterableRejected(() -> BigQueryExecutor.toEntity(fields, row, IterableElements.class), "List<Iterable<Object>>");
        assertIterableRejected(() -> BigQueryExecutor.toList(tableResult(fields, List.of(row)), IterableElements.class), "toList");

        final FieldValueList emptyPoint = FieldValueList.of(List.of(fixBqRepeated(), value, value, value), fields);
        final IterableElements elements = BigQueryExecutor.toEntity(fields, emptyPoint, IterableElements.class);
        assertEquals(List.of(), elements.getPoint());
        assertEquals(1, elements.getLists().size());
        assertEquals("a", elements.getLists().get(0).get(0));
        assertEquals("1", String.valueOf(elements.getLists().get(0).get(1)));
        assertEquals("a", elements.getMaps().get(0).get("x"));
        assertInstanceOf(Map.class, elements.getObjects().get(0));
    }

    // ---------------------------------------------------------------------------------------------------------------------
    // Per-result column-to-property plan reuse for nested STRUCT and REPEATED STRUCT beans
    // ---------------------------------------------------------------------------------------------------------------------

    @Test
    public void repeatedStructBeanElementsShareOnePlanPerValue() throws Exception {
        final FieldList sub = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("at", StandardSQLTypeName.TIMESTAMP));
        final FieldList fields = FieldList.of(verifyRepeatedStruct("periods", sub), verifyRepeatedStruct("history", sub));
        final List<FieldValue> elements = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            elements.add(fixBqRecord(verifyCell("n" + i), verifyCell(String.valueOf(1_700_000_000L + i))));
        }

        final FieldValue value = FieldValue.of(FieldValue.Attribute.REPEATED, FieldValueList.of(elements));
        final FieldValueList row = FieldValueList.of(List.of(value, value), fields);
        final AtomicInteger periodPlans = new AtomicInteger();
        final PlanHolder holder;

        try (MockedStatic<QueryUtil> ignored = mockStatic(QueryUtil.class, invocation -> {
            if ("columnToPropNameMap".equals(invocation.getMethod().getName()) && invocation.getArgument(0) == PlanPeriod.class) {
                periodPlans.incrementAndGet();
            }
            return invocation.callRealMethod();
        })) {
            holder = BigQueryExecutor.toEntity(fields, row, PlanHolder.class);
        }

        assertEquals(2, periodPlans.get(), "one plan per REPEATED STRUCT value, not one per element");
        assertEquals(5, holder.getPeriods().size());
        assertEquals(5, holder.getHistory().length);

        for (int i = 0; i < 5; i++) {
            assertEquals("n" + i, holder.getPeriods().get(i).getName());
            assertEquals(Instant.ofEpochSecond(1_700_000_000L + i), holder.getPeriods().get(i).getAt());
            assertEquals("n" + i, holder.getHistory()[i].getName());
            assertEquals(Instant.ofEpochSecond(1_700_000_000L + i), holder.getHistory()[i].getAt());
        }

        final FieldValueList narrow = FieldValueList.of(List.of(fixBqRepeated(fixBqRecord(verifyCell("n"))), fixBqRepeated()), fields);
        assertEquals("Schema field count (2) does not match row value count (1)",
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(fields, narrow, PlanHolder.class)).getMessage());
    }

    @Test
    public void repeatedStructElementPlanIsBuiltOncePerResult() throws Exception {
        final FieldList fields = FieldList.of(Field.of("id", StandardSQLTypeName.STRING), verifyRepeatedStruct("items", PLAN_ITEM_FIELDS));
        final List<FieldValueList> rows = List.of(
                FieldValueList.of(
                        List.of(verifyCell("o1"), fixBqRepeated(fixBqRecord(verifyCell("a"), verifyCell("1")), fixBqRecord(verifyCell("b"), verifyCell(null)))),
                        fields),
                FieldValueList.of(List.of(verifyCell("o2"), fixBqRepeated()), fields),
                FieldValueList.of(List.of(verifyCell("o3"), fixBqRepeated(fixBqRecord(verifyCell("c"), verifyCell("3")))), fields));
        final TableResult result = tableResult(fields, rows);
        final BigQueryExecutor exec = executorReturning(result);

        final List<Callable<List<SimplePlanOrder>>> reads = List.of(() -> BigQueryExecutor.toList(result, SimplePlanOrder.class),
                () -> exec.stream(SimplePlanOrder.class, "SELECT id, items FROM t").toList());

        for (int i = 0; i < reads.size(); i++) {
            final AtomicInteger itemPlans = new AtomicInteger();
            final List<SimplePlanOrder> orders;

            try (MockedStatic<QueryUtil> ignored = mockStatic(QueryUtil.class, invocation -> {
                if ("columnToPropNameMap".equals(invocation.getMethod().getName()) && invocation.getArgument(0) == PlanItem.class) {
                    itemPlans.incrementAndGet();
                }
                return invocation.callRealMethod();
            })) {
                orders = reads.get(i).call();
            }

            assertEquals(1, itemPlans.get(), "read " + i);
            assertEquals(List.of("o1", "o2", "o3"), orders.stream().map(SimplePlanOrder::getId).toList(), "read " + i);
            assertEquals(List.of("a", "b"), orders.get(0).getItems().stream().map(PlanItem::getName).toList(), "read " + i);
            assertEquals(1L, orders.get(0).getItems().get(0).getQty(), "read " + i);
            assertNull(orders.get(0).getItems().get(1).getQty(), "read " + i);
            assertEquals(List.of(), orders.get(1).getItems(), "read " + i);
            assertEquals("c", orders.get(2).getItems().get(0).getName(), "read " + i);
            assertEquals(3L, orders.get(2).getItems().get(0).getQty(), "read " + i);
        }

        final List<FieldValueList> narrowRows = List.of(rows.get(0),
                FieldValueList.of(List.of(verifyCell("o4"), fixBqRepeated(fixBqRecord(verifyCell("n")))), fields));
        assertEquals("Schema field count (2) does not match row value count (1)",
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(tableResult(fields, narrowRows), SimplePlanOrder.class))
                        .getMessage());
    }

    @Test
    public void structBeanPropertyPlansAreBuiltOncePerResult() throws Exception {
        final TableResult result = tableResult(PLAN_ORDER_FIELDS, planOrderRows());
        final BigQueryExecutor exec = executorReturning(result);
        final List<Callable<List<PlanOrder>>> reads = List.of(() -> BigQueryExecutor.toList(result, PlanOrder.class),
                () -> exec.list(PlanOrder.class, "SELECT * FROM t"), () -> exec.stream(PlanOrder.class, "SELECT * FROM t").toList());

        for (int i = 0; i < reads.size(); i++) {
            final Map<Class<?>, AtomicInteger> counts = nestedCounters();
            final List<PlanOrder> orders = countingPlans(counts, reads.get(i));

            assertEquals(1, counts.get(PlanCustomer.class).get(), "customer plans, read " + i);
            assertEquals(1, counts.get(FixBq2Box.class).get(), "box plans, read " + i);
            assertEquals(2, counts.get(PlanItem.class).get(), "item plans, read " + i);
            assertPlanOrders(orders, "read " + i);
        }
    }

    @Test
    public void extractDataNestedPlansAreBuiltOncePerResult() throws Exception {
        final TableResult result = tableResult(PLAN_ORDER_FIELDS, planOrderRows());
        final Map<Class<?>, AtomicInteger> counts = nestedCounters();
        final Dataset dataset = countingPlans(counts, () -> BigQueryExecutor.extractData(result, PlanOrder.class));

        assertEquals(1, counts.get(PlanCustomer.class).get(), "customer plans");
        assertEquals(1, counts.get(FixBq2Box.class).get(), "box plans");
        assertEquals(2, counts.get(PlanItem.class).get(), "item plans");

        final List<Object> customers = dataset.getColumn("customer");
        assertPlanCustomer((PlanCustomer) customers.get(0), "c1", 30L, List.of("a", "b"), Arrays.asList(1L, null), "row 0");
        assertNull(customers.get(1));
        assertPlanCustomer((PlanCustomer) customers.get(2), "c3", 50L, List.of("c"), List.of(3L), "row 2");

        final List<Object> boxes = dataset.getColumn("box");
        assertPlanBox(boxes.get(0), 7, "row 0");
        assertPlanBox(boxes.get(1), 8, "row 1");
        assertPlanBox(boxes.get(2), 9, "row 2");

        final List<Object> items = dataset.getColumn("items");
        assertPlanItems(castPlanItems(items.get(0)), List.of("x"), List.of(9L), "row 0");
        assertEquals(List.of(), items.get(1));
        assertPlanItems(castPlanItems(items.get(2)), List.of("y", "z"), Arrays.asList(10L, null), "row 2");
    }

    @Test
    public void differentSubSchemasForTheSameBeanClassesMapIndependently() throws Exception {
        final FieldList itemFields2 = FieldList.of(Field.of("qty", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        final FieldList customerFields2 = FieldList.of(verifyRepeatedStruct("items", itemFields2), Field.of("extra", StandardSQLTypeName.STRING),
                Field.of("age", StandardSQLTypeName.INT64), Field.of("name", StandardSQLTypeName.STRING));
        final FieldList orderFields2 = FieldList.of(fixBq2Struct("customer", customerFields2), Field.of("id", StandardSQLTypeName.STRING),
                verifyRepeatedStruct("items", itemFields2));
        final List<FieldValueList> rows2 = List.of(
                FieldValueList.of(List.of(
                        fixBqRecord(fixBqRepeated(fixBqRecord(verifyCell("4"), verifyCell("p"))), verifyCell("ignored"), verifyCell("60"), verifyCell("c4")),
                        verifyCell("o4"), fixBqRepeated(fixBqRecord(verifyCell("5"), verifyCell("q")))), orderFields2),
                FieldValueList.of(List.of(fixBqRecord(fixBqRepeated(), verifyCell(null), verifyCell("70"), verifyCell("c5")), verifyCell("o5"),
                        fixBqRepeated(fixBqRecord(verifyCell(null), verifyCell("r")))), orderFields2));
        final TableResult first = tableResult(PLAN_ORDER_FIELDS, planOrderRows());
        final TableResult second = tableResult(orderFields2, rows2);

        for (int pass = 0; pass < 2; pass++) {
            final List<PlanOrder> a = BigQueryExecutor.toList(pass == 0 ? first : second, PlanOrder.class);
            final List<PlanOrder> b = BigQueryExecutor.toList(pass == 0 ? second : first, PlanOrder.class);
            final List<PlanOrder> orders = pass == 0 ? a : b;
            final List<PlanOrder> orders2 = pass == 0 ? b : a;

            assertPlanOrders(orders, "pass " + pass);
            assertEquals(List.of("o4", "o5"), orders2.stream().map(PlanOrder::getId).toList(), "pass " + pass);
            assertPlanCustomer(orders2.get(0).getCustomer(), "c4", 60L, List.of("p"), List.of(4L), "pass " + pass);
            assertPlanCustomer(orders2.get(1).getCustomer(), "c5", 70L, List.of(), List.of(), "pass " + pass);
            assertNull(orders2.get(0).getBox(), "pass " + pass);
            assertPlanItems(orders2.get(0).getItems(), List.of("q"), List.of(5L), "pass " + pass);
            assertPlanItems(orders2.get(1).getItems(), List.of("r"), Arrays.asList((Long) null), "pass " + pass);
        }

        final Dataset dataset = BigQueryExecutor.extractData(first, PlanOrder.class);
        final Dataset dataset2 = BigQueryExecutor.extractData(second, PlanOrder.class);
        assertPlanCustomer((PlanCustomer) dataset.getColumn("customer").get(0), "c1", 30L, List.of("a", "b"), Arrays.asList(1L, null), "dataset");
        assertPlanCustomer((PlanCustomer) dataset2.getColumn("customer").get(0), "c4", 60L, List.of("p"), List.of(4L), "dataset2");
        assertPlanCustomer((PlanCustomer) dataset2.getColumn("customer").get(1), "c5", 70L, List.of(), List.of(), "dataset2");
        assertPlanItems(castPlanItems(dataset2.getColumn("items").get(1)), List.of("r"), Arrays.asList((Long) null), "dataset2");
    }

    @Test
    public void narrowStructAfterCachedPlanStillFails() throws Exception {
        final List<FieldValueList> rows = List.of(planOrderRows().get(0), FieldValueList.of(
                List.of(verifyCell("o9"), fixBqRecord(verifyCell("c9"), verifyCell("1")), fixBqRecord(verifyCell("1")), fixBqRepeated()), PLAN_ORDER_FIELDS));

        assertEquals("Schema field count (3) does not match row value count (2)",
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(tableResult(PLAN_ORDER_FIELDS, rows), PlanOrder.class))
                        .getMessage());
        assertEquals("Schema field count (3) does not match row value count (2)",
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.extractData(tableResult(PLAN_ORDER_FIELDS, rows), PlanOrder.class))
                        .getMessage());
    }

    @Test
    public void publicToEntityBuildsItsPlansPerCall() throws Exception {
        final FieldValueList row = planOrderRows().get(0);

        for (int call = 1; call <= 2; call++) {
            final Map<Class<?>, AtomicInteger> counts = nestedCounters();
            final PlanOrder order = countingPlans(counts, () -> BigQueryExecutor.toEntity(PLAN_ORDER_FIELDS, row, PlanOrder.class));

            assertEquals(1, counts.get(PlanCustomer.class).get(), "call " + call);
            assertEquals(1, counts.get(FixBq2Box.class).get(), "call " + call);
            assertEquals(2, counts.get(PlanItem.class).get(), "call " + call);
            assertPlanCustomer(order.getCustomer(), "c1", 30L, List.of("a", "b"), Arrays.asList(1L, null), "call " + call);
            assertPlanBox(order.getBox(), 7, "call " + call);
            assertPlanItems(order.getItems(), List.of("x"), List.of(9L), "call " + call);
        }
    }

    @Test
    public void encodedBeanSkipsUnmappedAndDottedColumnsAndRejectsUnmappedAlias() {
        final FieldList subFields = FieldList.of(Field.of("city", StandardSQLTypeName.STRING), Field.of("tag", StandardSQLTypeName.STRING),
                Field.of("loc.lat", StandardSQLTypeName.FLOAT64), Field.of("unknown_col", StandardSQLTypeName.STRING));
        final FieldList fields = FieldList.of(fixBq2Struct("entry", subFields));
        final FieldValueList row = FieldValueList.of(List.of(verifyCell("{\"city\":\"NYC\",\"tag\":\"vip\"}")), fields);

        final EncodedBeanHolder holder = BigQueryExecutor.toEntity(fields, row, EncodedBeanHolder.class);
        assertEquals("NYC", holder.entry().getCity());
        assertEquals(Optional.of("vip"), holder.entry().getTag());

        // Alias matching a getter-only (read-only) column (propInfos[index] == null) is rejected in readEncodedBean (L972)
        final FieldList aliasSub = FieldList.of(Field.of("upc", StandardSQLTypeName.STRING));
        final FieldList aliasFields = FieldList.of(fixBq2Struct("entry", aliasSub));
        final FieldValueList aliasRow = FieldValueList.of(List.of(verifyCell("{\"UPC\":\"x\"}")), aliasFields);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(aliasFields, aliasRow, ReadOnlyShadowHolder.class));
    }

    @Test
    public void rawJsonTextAndFieldlessPropertiesCoverAnnotationAndEmptyOptionalBranches() {
        final FieldList fields = FieldList.of(Field.of("raw", StandardSQLTypeName.STRING), Field.of("annotated_plain", StandardSQLTypeName.STRING),
                Field.of("virtual_text", StandardSQLTypeName.STRING),
                verifyRepeatedStruct("repeated_raw", FieldList.of(Field.of("a", StandardSQLTypeName.STRING))));

        // raw = null, raw = String, raw = OptionalInt.empty() (empty primitive optional -> null), raw = Holder.of("") (non-primitive empty -> "")
        final FieldValueList row1 = FieldValueList.of(List.of(verifyCell(null), verifyCell("hello"), verifyCell("virt"), verifyCell("not-a-list")), fields);
        final RawAndVirtualBean b1 = BigQueryExecutor.toEntity(fields, row1, RawAndVirtualBean.class);
        assertNull(b1.getRaw());
        assertEquals("hello", b1.getAnnotatedPlain());
        assertEquals("virt", b1.getVirtualText());
        assertEquals("not-a-list", b1.getRepeatedRaw());

        final FieldValueList row2 = FieldValueList
                .of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, OptionalInt.empty()), verifyCell("x"), verifyCell("y"), verifyCell(null)), fields);
        assertNull(BigQueryExecutor.toEntity(fields, row2, RawAndVirtualBean.class).getRaw());

        final FieldValueList row3 = FieldValueList
                .of(List.of(FieldValue.of(FieldValue.Attribute.PRIMITIVE, new StringBuilder("")), verifyCell("x"), verifyCell("y"), verifyCell(null)), fields);
        assertEquals("", BigQueryExecutor.toEntity(fields, row3, RawAndVirtualBean.class).getRaw());

        final FieldValueList row4 = FieldValueList.of(List.of(verifyCell("already"), verifyCell("x"), verifyCell("y"), verifyCell(null)), fields);
        assertEquals("already", BigQueryExecutor.toEntity(fields, row4, RawAndVirtualBean.class).getRaw());
    }

    @Test
    public void entityMapSubclassesCoverStructFallbackNestedJsonTokensAndWrapperElements() {
        // Verify JSONType<Map> triggers isEntityMapType (!type.isMap() && Map.isAssignableFrom(javaType))
        final var entityLongKeyType = com.landawn.abacus.type.Type.of("JSON<com.landawn.abacus.da.gcp.BigQueryStructuredMappingTest$LongKeyObjMap>");
        assertTrue(!entityLongKeyType.isMap() && Map.class.isAssignableFrom(entityLongKeyType.javaType()));

        // STRUCT -> JSON<LongKeyObjMap> (memberType==Object, isTypedContainer==true via Long key) hits convertFieldMap fallback (L1353, L1363, L1364)
        // STRUCT -> JSON<Counts> (memberType==Long != Object) hits effectiveElementType branch (L1353)
        // STRUCT JSON string -> JSON<EntityStrMap> hits !isEntityMapType(type) in readEncodedRecord (L2653)
        final FieldList structFields = FieldList.of(
                fixBq2Struct("obj_map", FieldList.of(Field.of("1", StandardSQLTypeName.STRING), Field.of("2", StandardSQLTypeName.INT64))),
                fixBq2Struct("counts_map", FieldList.of(Field.of("a", StandardSQLTypeName.INT64))),
                fixBq2Struct("str_map", FieldList.of(Field.of("a", StandardSQLTypeName.STRING))));
        final FieldValueList structRow = FieldValueList
                .of(List.of(fixBqRecord(verifyCell("x"), verifyCell("5")), fixBqRecord(verifyCell("9")), verifyCell("{\"a\":\"y\"}")), structFields);
        final EntityMapHolder holder = BigQueryExecutor.toEntity(structFields, structRow, EntityMapHolder.class);
        assertEquals("x", holder.objMap().get(1L));
        assertEquals("5", holder.objMap().get(2L));
        assertEquals(9L, holder.countsMap().get("a"));
        assertEquals("y", holder.strMap().get("a"));

        // Nested JSON<LinkedHashMap<String, JSON>> decoded from JSON including null entry (L1738-L1739, L1748)
        // STRUCT -> JSON<Counts>[] (L1860), Optional<JSON<Counts>>[] & Holder<JSON<Counts>>[] (L1902)
        final FieldList jsonFields = FieldList.of(Field.of("nested", StandardSQLTypeName.JSON),
                fixBq2Struct("by_key", FieldList.of(Field.of("k", StandardSQLTypeName.JSON))),
                fixBq2Struct("opt_by_key", FieldList.of(Field.of("k", StandardSQLTypeName.JSON), Field.of("present", StandardSQLTypeName.JSON))),
                fixBq2Struct("holder_by_key", FieldList.of(Field.of("k", StandardSQLTypeName.JSON))));
        final FieldValueList jsonRow = FieldValueList.of(List.of(verifyCell("{\"first\":{\"n\":7},\"second\":null}"), fixBqRecord(verifyCell("{\"n\":9}")),
                fixBqRecord(verifyCell("null"), verifyCell("{\"n\":11}")), fixBqRecord(verifyCell("null"))), jsonFields);
        final NestedEntityMapHolder nested = BigQueryExecutor.toEntity(jsonFields, jsonRow, NestedEntityMapHolder.class);
        assertEquals(7, nested.nested().get("first").get("n"));
        assertNull(nested.nested().get("second"));
        assertEquals(9L, nested.byKey()[0].get("n"));
        assertEquals(Optional.empty(), nested.optByKey()[0]);
        assertEquals(11L, nested.optByKey()[1].orElseThrow().get("n"));
        assertNull(nested.holderByKey()[0]);
    }

    @Test
    public void structWithoutSubFieldsAndPrimitiveByteStructVariantsCoverFallbackPaths() {
        // 1-field BYTES vs 1-field INT64 vs 2-field BYTES vs REPEATED STRUCT -> byte[] (L1322-L1323)
        final FieldList byteStructFields = FieldList.of(fixBq2Struct("one_bytes", FieldList.of(Field.of("b", StandardSQLTypeName.BYTES))),
                fixBq2Struct("one_int", FieldList.of(Field.of("n", StandardSQLTypeName.INT64))),
                fixBq2Struct("two_bytes", FieldList.of(Field.of("b1", StandardSQLTypeName.INT64), Field.of("b2", StandardSQLTypeName.INT64))),
                verifyRepeatedStruct("repeated_bytes", FieldList.of(Field.of("b", StandardSQLTypeName.INT64))),
                verifyRepeatedStruct("repeated_int_arrays", FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64))));
        final FieldValueList byteRow = FieldValueList
                .of(List.of(fixBqRecord(verifyCell("AQI=")), fixBqRecord(verifyCell("65")), fixBqRecord(verifyCell("1"), verifyCell("2")),
                        fixBqRepeated(fixBqRecord(verifyCell("9"))), fixBqRepeated(fixBqRecord(verifyCell("3"), verifyCell("4")))), byteStructFields);
        final ByteStructVariants bsv = BigQueryExecutor.toEntity(byteStructFields, byteRow, ByteStructVariants.class);
        assertArrayEquals(new byte[] { 1, 2 }, bsv.oneBytes());
        assertArrayEquals(new byte[] { 65 }, bsv.oneInt());
        assertArrayEquals(new byte[] { 1, 2 }, bsv.twoBytes());
        assertArrayEquals(new byte[] { 9 }, bsv.repeatedBytes().getFirst());
        assertArrayEquals(new int[] { 3, 4 }, bsv.repeatedIntArrays().getFirst());

        // STRUCT field without subFields (attached schema on FieldValueList) -> Map, ArrayBlockingQueue, Box<Long>, List<Long>[], Iterable, String
        final FieldList attachedBool = FieldList.of(Field.of("flag", StandardSQLTypeName.BOOL));
        final FieldValueList boolRecord = FieldValueList.of(List.of(verifyCell("true")), attachedBool);
        final FieldValueList nullBoolRecord = FieldValueList.of(List.of(verifyCell(null)), attachedBool);
        final FieldList attachedLong = FieldList.of(Field.of("value", StandardSQLTypeName.INT64));
        final FieldValueList longRecord = FieldValueList.of(List.of(verifyCell("42")), attachedLong);
        final FieldList attachedNested = FieldList.of(Field.of("items", StandardSQLTypeName.JSON));
        final FieldValueList listArrRecord = FieldValueList.of(List.of(verifyCell("[1,2]")), attachedNested);

        final FieldList noSubFields = FieldList.of(Field.of("bool_map", StandardSQLTypeName.STRING), Field.of("box", StandardSQLTypeName.STRING),
                Field.of("list_arr", StandardSQLTypeName.STRING), Field.of("raw_text", StandardSQLTypeName.STRING));
        final FieldValueList noSubRow = FieldValueList.of(
                List.of(FieldValue.of(FieldValue.Attribute.RECORD, boolRecord), FieldValue.of(FieldValue.Attribute.RECORD, longRecord),
                        FieldValue.of(FieldValue.Attribute.RECORD, listArrRecord),
                        FieldValue.of(FieldValue.Attribute.REPEATED, Arrays.asList(FieldValue.of(FieldValue.Attribute.RECORD, boolRecord), verifyCell(null)))),
                noSubFields);
        final NoSubFieldTargets targets = BigQueryExecutor.toEntity(noSubFields, noSubRow, NoSubFieldTargets.class);
        assertEquals(Map.of("flag", Boolean.TRUE), targets.boolMap());
        assertEquals(42L, targets.box().getValue());
        assertEquals(List.of(1L, 2L), targets.listArr()[0]);
        assertEquals("[{\"flag\": \"true\"}, null]", targets.rawText());

        // Queue rejecting null from subFields == null STRUCT (L1369)
        final FieldList queueField = FieldList.of(Field.of("queue", StandardSQLTypeName.STRING));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(queueField,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.RECORD, nullBoolRecord)), queueField), QueueStructHolder.class));

        // STRUCT without subFields containing nested RECORD into List<Iterable<Long>> (L1341, L4741), and i >= subFields.size()
        final FieldList iterField = FieldList.of(Field.of("items", StandardSQLTypeName.STRING));
        final FieldValueList nestedRec = FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.RECORD, longRecord)), attachedLong);
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(iterField,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.RECORD, nestedRec)), iterField), IterableStructHolder.class));

        final FieldList narrowIterField = FieldList.of(fixBq2Struct("items", FieldList.of(Field.of("a", StandardSQLTypeName.INT64))));
        final FieldValueList wideRec = FieldValueList.of(List.of(verifyCell("1"), FieldValue.of(FieldValue.Attribute.RECORD, longRecord)));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(narrowIterField,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.RECORD, wideRec)), narrowIterField), IterableStructHolder.class));

        // STRUCT without subFields into plain bean Visit (L1387 subFields == null) and schema-less RECORD into Map<String, Long> (L1606 fields == null)
        final FieldList visitAttached = FieldList.of(Field.of("city", StandardSQLTypeName.STRING));
        final FieldValueList visitRec = FieldValueList.of(List.of(verifyCell("Boston")), visitAttached);
        final FieldList noSubVisitField = FieldList.of(Field.of("visit", StandardSQLTypeName.STRING));
        assertEquals("Boston",
                BigQueryExecutor
                        .toEntity(noSubVisitField, FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.RECORD, visitRec)), noSubVisitField),
                                PlainVisitStructHolder.class)
                        .visit()
                        .getCity());

        final FieldList noSubMapField = FieldList.of(Field.of("m", StandardSQLTypeName.STRING));
        assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toEntity(noSubMapField, FieldValueList.of(List.of(fixBqRecord(verifyCell("1"))), noSubMapField), LongMapHolder.class));

        // STRUCT with manual ByteBuffer, byte[], List, FieldValue, Optional mapped to Map<String, String> (L1438)
        final FieldList textStructFields = FieldList
                .of(fixBq2Struct("m", FieldList.of(Field.of("buf", StandardSQLTypeName.BYTES), Field.of("arr", StandardSQLTypeName.BYTES),
                        Field.of("lst", StandardSQLTypeName.STRING), Field.of("fv", StandardSQLTypeName.STRING), Field.of("opt", StandardSQLTypeName.STRING))));
        final FieldValueList textStructRow = FieldValueList.of(
                List.of(fixBqRecord(FieldValue.of(FieldValue.Attribute.PRIMITIVE, ByteBuffer.wrap(new byte[] { 1, 2 })),
                        FieldValue.of(FieldValue.Attribute.PRIMITIVE, new byte[] { 3, 4 }), FieldValue.of(FieldValue.Attribute.PRIMITIVE, List.of("a")),
                        FieldValue.of(FieldValue.Attribute.PRIMITIVE, verifyCell("v")), FieldValue.of(FieldValue.Attribute.PRIMITIVE, Optional.of("w")))),
                textStructFields);
        final StringMapHolder textMapRes = BigQueryExecutor.toEntity(textStructFields, textStructRow, StringMapHolder.class);
        assertEquals("AQI=", textMapRes.m().get("buf"));
        assertEquals("AwQ=", textMapRes.m().get("arr"));
        assertEquals("v", textMapRes.m().get("fv"));
        assertEquals("w", textMapRes.m().get("opt"));

        // Mismatched width STRUCT into Map<String, Long> (L1420, L1606) and non-bean STRUCT in multi-row toList (L1387)
        final FieldList twoLongSub = FieldList.of(Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64));
        final FieldList mismatchFields = FieldList.of(fixBq2Struct("m", twoLongSub));
        assertThrows(IllegalArgumentException.class,
                () -> BigQueryExecutor.toEntity(mismatchFields, FieldValueList.of(List.of(fixBqRecord(verifyCell("1"))), mismatchFields), LongMapHolder.class));

        final FieldList nonBeanStructFields = FieldList.of(fixBq2Struct("val", FieldList.of(Field.of("x", StandardSQLTypeName.STRING))),
                fixBq2Struct("comparables", FieldList.of(Field.of("c", StandardSQLTypeName.STRING))));
        final List<FieldValueList> nonBeanRows = List.of(
                FieldValueList.of(List.of(fixBqRecord(verifyCell("a")), fixBqRecord(verifyCell("b"))), nonBeanStructFields),
                FieldValueList.of(List.of(fixBqRecord(verifyCell("c")), fixBqRecord(verifyCell("d"))), nonBeanStructFields));
        final List<NonBeanStructRow> mapped = BigQueryExecutor.toList(tableResult(nonBeanStructFields, nonBeanRows), NonBeanStructRow.class);
        assertEquals("a", mapped.get(0).val());
        assertEquals("b", mapped.get(0).comparables()[0]);
        assertEquals("c", mapped.get(1).val());
    }

    @Test
    public void encodedStructMembersWrapperElementsAndRecordAssignmentCoverEdgeBranches() {
        // Record assignment with parameterized Comparable, non-Comparable bean, raw Optional, and unwrapped non-matching Optional<Long> (L1241, L1243)
        final FieldList recFields = FieldList.of(fixBq2Struct("comp", FieldList.of(Field.of("value", StandardSQLTypeName.INT64))),
                fixBq2Struct("visit", FieldList.of(Field.of("city", StandardSQLTypeName.STRING))), Field.of("raw_opt", StandardSQLTypeName.STRING),
                Field.of("opt_long", StandardSQLTypeName.FLOAT64));
        final FieldValueList recRow = FieldValueList.of(List.of(fixBqRecord(verifyCell("7")), fixBqRecord(verifyCell("SF")), verifyCell("hi"),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, Integer.valueOf(19))), recFields);
        final ImmutableEdgeRecord rec = BigQueryExecutor.toEntity(recFields, recRow, ImmutableEdgeRecord.class);
        assertEquals(7L, rec.comp().value());
        assertEquals("SF", rec.visit().getCity());
        assertEquals(Optional.of("hi"), rec.rawOpt());
        assertEquals(Optional.of(19L), rec.optLong());

        // Outer STRUCT containing nested STRUCT / REPEATED STRUCT / StringBuilder / Optional<String> / Optional<List<String>> / Optional<Integer> (L1836-L1840, L1859, L1891, L1907)
        final Field nestedIntStruct = fixBq2Struct("s", FieldList.of(Field.of("n", StandardSQLTypeName.INT64)));
        final Field nestedRepStruct = verifyRepeatedStruct("r", FieldList.of(Field.of("n", StandardSQLTypeName.INT64)));
        final Field nestedRepStr = fixBqRepeatedField("tags", StandardSQLTypeName.STRING);
        final FieldList outerFields = FieldList.of(fixBq2Struct("opt_lists", FieldList.of(nestedIntStruct)),
                fixBq2Struct("builders", FieldList.of(nestedIntStruct, nestedRepStruct)), fixBq2Struct("opt_strings", FieldList.of(nestedRepStr)),
                fixBq2Struct("opt_rep_lists", FieldList.of(nestedRepStr)),
                fixBq2Struct("opt_ints", FieldList.of(Field.of("num", StandardSQLTypeName.FLOAT64))));
        final FieldValueList outerRow = FieldValueList.of(List.of(fixBqRecord(verifyCell("[9]")), fixBqRecord(verifyCell("plain"), verifyCell("rep")),
                fixBqRecord(fixBqRepeated(verifyCell("a"), verifyCell("b"))), fixBqRecord(fixBqRepeated(verifyCell("x"), verifyCell("y"))),
                fixBqRecord(FieldValue.of(FieldValue.Attribute.PRIMITIVE, 12L))), outerFields);
        final OuterElementCases cases = BigQueryExecutor.toEntity(outerFields, outerRow, OuterElementCases.class);
        assertEquals(Optional.of(List.of(9L)), cases.optLists().get("s"));
        assertEquals("plain", cases.builders().get("s").toString());
        assertEquals("rep", cases.builders().get("r").toString());
        assertEquals(Optional.of("[\"a\", \"b\"]"), cases.optStrings().get("tags"));
        assertEquals(Optional.of(List.of("x", "y")), cases.optRepLists().get("tags"));
        assertEquals(Optional.of(12), cases.optInts().get("num"));

        // Path element inside STRUCT(JSON) leaves String after JSON_READER and calls convertSupplied at L1865
        final FieldList pathStructFields = FieldList.of(fixBq2Struct("paths", FieldList.of(Field.of("p", StandardSQLTypeName.JSON))));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(pathStructFields,
                FieldValueList.of(List.of(fixBqRecord(verifyCell("\"dir/file.txt\""))), pathStructFields), PathArrayHolder.class));

        // Unsupported element class in STRUCT array fails conversion at L1865
        final FieldList badElemFields = FieldList.of(fixBq2Struct("dates", FieldList.of(Field.of("d", StandardSQLTypeName.STRING))));
        assertThrows(RuntimeException.class, () -> BigQueryExecutor.toEntity(badElemFields,
                FieldValueList.of(List.of(fixBqRecord(verifyCell("not-a-date"))), badElemFields), CloudDateListHolder.class));

        // Encoded record edge cases: row==null non-integral (L2672), row==null blank/non-String (L2678), JSON null (L2626),
        // non-object token for Map (L2640), needsEncodedMembers buffer sequence (L2698), repeated primitive array (L2756), JSON sub-field integral (L2777)
        final FieldList encodedEdgeFields = FieldList.of(fixBq2Struct("ts_list", FieldList.of(Field.of("t", StandardSQLTypeName.TIMESTAMP))),
                fixBq2Struct("int_list", FieldList.of(Field.of("n", StandardSQLTypeName.INT64))),
                fixBq2Struct("null_map", FieldList.of(Field.of("city", StandardSQLTypeName.STRING))),
                fixBq2Struct("buf_lists", FieldList.of(fixBqRepeatedField("b", StandardSQLTypeName.BYTES))),
                fixBq2Struct("rep_prim_bean", FieldList.of(fixBqRepeatedField("nums", StandardSQLTypeName.INT64), Field.of("j", StandardSQLTypeName.JSON))));
        final FieldValueList edgeRow = FieldValueList.of(List.of(verifyCell("1700000000"), verifyCell("   "), verifyCell(null),
                verifyCell("{\"b\":[\"AQI=\"]}"), verifyCell("{\"nums\":[1,2],\"j\":5}")), encodedEdgeFields);
        final EncodedEdgeTargets edges = BigQueryExecutor.toEntity(encodedEdgeFields, edgeRow, EncodedEdgeTargets.class);
        assertEquals(List.of(Instant.ofEpochMilli(1_700_000_000L)), edges.tsList());
        assertNull(edges.intList());
        assertEquals(Optional.empty(), edges.nullMap());
        assertArrayEquals(new byte[] { 1, 2 }, edges.bufLists().get("b").getFirst().array());
        assertArrayEquals(new int[] { 1, 2 }, edges.repPrimBean().nums());
        assertEquals(5L, edges.repPrimBean().j());

        // Encoded STRUCT with JSON "null" short-circuits readEncodedRecord via isJsonNull (L2626)
        final FieldList nullStructField = FieldList.of(fixBq2Struct("null_map", FieldList.of(Field.of("city", StandardSQLTypeName.STRING))));
        assertThrows(RuntimeException.class,
                () -> BigQueryExecutor.toEntity(nullStructField, FieldValueList.of(List.of(verifyCell("null")), nullStructField), EncodedEdgeTargets.class));

        // Non-String non-Number value in readPlainStruct for 1-field INT64 STRUCT -> readEncodedRecord row==null, text==null (L2678)
        final FieldList repIntStruct = FieldList.of(verifyRepeatedStruct("rows", FieldList.of(Field.of("n", StandardSQLTypeName.INT64))));
        assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toEntity(repIntStruct,
                FieldValueList.of(List.of(FieldValue.of(FieldValue.Attribute.REPEATED, List.of(Boolean.TRUE))), repIntStruct), RepeatedIntListHolder.class));

        // Non-object JSON token inside an encoded STRUCT for a Map member (L2640)
        final FieldList nestedMapStruct = FieldList
                .of(fixBq2Struct("nested", FieldList.of(fixBq2Struct("m", FieldList.of(Field.of("k", StandardSQLTypeName.INT64))))));
        assertThrows(RuntimeException.class, () -> BigQueryExecutor.toEntity(nestedMapStruct,
                FieldValueList.of(List.of(verifyCell("{\"m\":[1,2]}")), nestedMapStruct), NestedMapStructHolder.class));

        // needsEncodedMembers & readEncodedMember remaining branches (L2698, L2703, L2709, L2710, L2779)
        final FieldList needsFields = FieldList.of(fixBq2Struct("buf_map", FieldList.of(Field.of("b", StandardSQLTypeName.BYTES))),
                fixBq2Struct("prim_arr_map", FieldList.of(fixBqRepeatedField("d", StandardSQLTypeName.FLOAT64))),
                fixBq2Struct("nested_int_list", FieldList.of(fixBq2Struct("sub", FieldList.of(Field.of("n", StandardSQLTypeName.INT64))))),
                fixBq2Struct("non_ts_instants",
                        FieldList.of(Field.of("s", StandardSQLTypeName.STRING), Field.of("n", StandardSQLTypeName.INT64),
                                fixBqRepeatedField("r", StandardSQLTypeName.STRING))),
                fixBq2Struct("ts_as_str", FieldList.of(Field.of("t", StandardSQLTypeName.TIMESTAMP))));
        final FieldValueList needsRow = FieldValueList.of(List.of(verifyCell("{\"b\":\"AQI=\"}"), verifyCell("{\"d\":[1.5,2.5]}"), verifyCell("[7]"),
                verifyCell("{\"s\":\"2024-01-02T00:00:00Z\"}"), verifyCell("{\"t\":\"1700000000\"}")), needsFields);
        final NeedsEncodedBranches needsRes = BigQueryExecutor.toEntity(needsFields, needsRow, NeedsEncodedBranches.class);
        assertArrayEquals(new byte[] { 1, 2 }, needsRes.bufMap().get("b").array());
        assertArrayEquals(new double[] { 1.5, 2.5 }, needsRes.primArrMap().get("d"));
        assertEquals(List.of(7L), needsRes.nestedIntList());
        assertEquals(Instant.parse("2024-01-02T00:00:00Z"), needsRes.nonTsInstants().get("s"));
        assertEquals("1700000000", needsRes.tsAsStr().t());
    }

    private static FieldValueList singleCellRow(final FieldValue cell) {
        return FieldValueList.of(List.of(cell));
    }

    private static void assertIterableRejected(final Executable executable, final String label) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, executable, label);
        assertEquals("A STRUCT value of field 'point' cannot be read into the Iterable type java.lang.Iterable; use a Collection (e.g. List), Map, "
                + "array, bean, Object or FieldValueList type instead", e.getMessage(), label);
    }

    private static TableResult tableResult(final FieldList fields, final List<FieldValueList> rows) {
        final TableResult result = mock(TableResult.class);
        when(result.getSchema()).thenReturn(Schema.of(fields));
        when(result.getTotalRows()).thenReturn((long) rows.size());
        when(result.getNumDmlAffectedRows()).thenReturn(null);
        when(result.iterateAll()).thenReturn(rows);
        when(result.getValues()).thenReturn(rows);
        return result;
    }

    private static BigQueryExecutor executorReturning(final TableResult result) throws Exception {
        final BigQuery client = mock(BigQuery.class);
        when(client.query(any(QueryJobConfiguration.class))).thenReturn(result);
        return new BigQueryExecutor(client);
    }

    private static FieldValue planItem(final String name, final String qty) {
        return fixBqRecord(verifyCell(name), verifyCell(qty));
    }

    private static List<FieldValueList> planOrderRows() {
        return List.of(
                FieldValueList
                        .of(List.of(verifyCell("o1"), fixBqRecord(verifyCell("c1"), verifyCell("30"), fixBqRepeated(planItem("a", "1"), planItem("b", null))),
                                fixBqRecord(verifyCell("7")), fixBqRepeated(planItem("x", "9"))), PLAN_ORDER_FIELDS),
                FieldValueList.of(List.of(verifyCell("o2"), verifyCell(null), fixBqRecord(verifyCell("8")), fixBqRepeated()), PLAN_ORDER_FIELDS),
                FieldValueList.of(List.of(verifyCell("o3"), fixBqRecord(verifyCell("c3"), verifyCell("50"), fixBqRepeated(planItem("c", "3"))),
                        fixBqRecord(verifyCell("9")), fixBqRepeated(planItem("y", "10"), planItem("z", null))), PLAN_ORDER_FIELDS));
    }

    private static <T> T countingPlans(final Map<Class<?>, AtomicInteger> counts, final Callable<T> call) throws Exception {
        try (MockedStatic<QueryUtil> ignored = mockStatic(QueryUtil.class, invocation -> {
            if ("columnToPropNameMap".equals(invocation.getMethod().getName())) {
                final AtomicInteger count = counts.get(invocation.getArgument(0));
                if (count != null) {
                    count.incrementAndGet();
                }
            }
            return invocation.callRealMethod();
        })) {
            return call.call();
        }
    }

    private static Map<Class<?>, AtomicInteger> nestedCounters() {
        final Map<Class<?>, AtomicInteger> counts = new LinkedHashMap<>();
        counts.put(PlanCustomer.class, new AtomicInteger());
        counts.put(FixBq2Box.class, new AtomicInteger());
        counts.put(PlanItem.class, new AtomicInteger());
        return counts;
    }

    private static void assertPlanItems(final List<PlanItem> items, final List<String> names, final List<Long> quantities, final String message) {
        assertEquals(names, items.stream().map(PlanItem::getName).toList(), message);
        assertEquals(quantities, items.stream().map(PlanItem::getQty).toList(), message);
    }

    private static void assertPlanCustomer(final PlanCustomer customer, final String name, final Long age, final List<String> itemNames,
            final List<Long> itemQuantities, final String message) {
        assertEquals(name, customer.getName(), message);
        assertEquals(age, customer.getAge(), message);
        assertPlanItems(customer.getItems(), itemNames, itemQuantities, message);
    }

    private static void assertPlanBox(final Object box, final long value, final String message) {
        assertInstanceOf(FixBq2Box.class, box, message);
        assertEquals(Long.valueOf(value), assertInstanceOf(Long.class, ((FixBq2Box<?>) box).getValue(), message), message);
    }

    private static void assertPlanOrders(final List<PlanOrder> orders, final String message) {
        assertEquals(List.of("o1", "o2", "o3"), orders.stream().map(PlanOrder::getId).toList(), message);
        assertPlanCustomer(orders.get(0).getCustomer(), "c1", 30L, List.of("a", "b"), Arrays.asList(1L, null), message);
        assertNull(orders.get(1).getCustomer(), message);
        assertPlanCustomer(orders.get(2).getCustomer(), "c3", 50L, List.of("c"), List.of(3L), message);
        assertPlanBox(orders.get(0).getBox(), 7, message);
        assertPlanBox(orders.get(1).getBox(), 8, message);
        assertPlanBox(orders.get(2).getBox(), 9, message);
        assertPlanItems(orders.get(0).getItems(), List.of("x"), List.of(9L), message);
        assertEquals(List.of(), orders.get(1).getItems(), message);
        assertPlanItems(orders.get(2).getItems(), List.of("y", "z"), Arrays.asList(10L, null), message);
    }

    @SuppressWarnings("unchecked")
    private static List<PlanItem> castPlanItems(final Object value) {
        return (List<PlanItem>) value;
    }

    @com.landawn.abacus.annotation.Entity
    public static class ComputedBaseEntity {
        @com.landawn.abacus.annotation.Id
        private String id;
        private String name;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getComputed() {
            return "c-" + name;
        }
    }

    public static class ComputedSubEntity extends ComputedBaseEntity {
    }

    public static class RepeatedBinaryTimestampEntity {
        private List<byte[]> data;
        private List<java.nio.ByteBuffer> buffers;
        private List<java.sql.Timestamp> timestamps;
        private java.time.Instant[] instants;
        private List<String> labels;

        public List<byte[]> getData() {
            return data;
        }

        public void setData(final List<byte[]> data) {
            this.data = data;
        }

        public List<java.nio.ByteBuffer> getBuffers() {
            return buffers;
        }

        public void setBuffers(final List<java.nio.ByteBuffer> buffers) {
            this.buffers = buffers;
        }

        public List<java.sql.Timestamp> getTimestamps() {
            return timestamps;
        }

        public void setTimestamps(final List<java.sql.Timestamp> timestamps) {
            this.timestamps = timestamps;
        }

        public java.time.Instant[] getInstants() {
            return instants;
        }

        public void setInstants(final java.time.Instant[] instants) {
            this.instants = instants;
        }

        public List<String> getLabels() {
            return labels;
        }

        public void setLabels(final List<String> labels) {
            this.labels = labels;
        }
    }

    // Entity with a List<String> property targeted by a REPEATED column.
    public static class TestEntityWithTags {
        private int id;
        private List<String> tags;

        public int getId() {
            return id;
        }

        public void setId(int id) {
            this.id = id;
        }

        public List<String> getTags() {
            return tags;
        }

        public void setTags(List<String> tags) {
            this.tags = tags;
        }
    }

    public static class VisitHolder {
        private List<Visit> visits;
        private Visit[] visitArray;

        public List<Visit> getVisits() {
            return visits;
        }

        public void setVisits(final List<Visit> visits) {
            this.visits = visits;
        }

        public Visit[] getVisitArray() {
            return visitArray;
        }

        public void setVisitArray(final Visit[] visitArray) {
            this.visitArray = visitArray;
        }
    }

    private static FieldValue verifyVisit(final String city, final String zip) {
        return FieldValue.of(FieldValue.Attribute.RECORD,
                FieldValueList.of(Arrays.asList(verifyCell(city), verifyCell(zip), verifyCell("1718900000.123456")), verifyVisitFields()));
    }

    private static FieldList verifyContainerFields() {
        return FieldList.of(Field.newBuilder("counts", StandardSQLTypeName.STRUCT, Field.of("x", StandardSQLTypeName.INT64)).build(),
                Field.newBuilder("pair", StandardSQLTypeName.STRUCT, Field.of("a", StandardSQLTypeName.INT64), Field.of("b", StandardSQLTypeName.INT64))
                        .build(),
                Field.newBuilder("nested", StandardSQLTypeName.STRUCT,
                        Field.newBuilder("m", StandardSQLTypeName.STRUCT, Field.of("x", StandardSQLTypeName.INT64)).build()).build(),
                Field.newBuilder("raw", StandardSQLTypeName.STRUCT, Field.of("x", StandardSQLTypeName.INT64)).build());
    }

    private static FieldValueList verifyContainerRow(final FieldList fields) {
        final FieldValue x11 = FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(verifyCell("11")), fields.get(0).getSubFields()));

        return FieldValueList.of(Arrays.asList(x11,
                FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(verifyCell("1"), verifyCell("2")), fields.get(1).getSubFields())),
                FieldValue.of(FieldValue.Attribute.RECORD, FieldValueList.of(Arrays.asList(x11), fields.get(2).getSubFields())), x11), fields);
    }

    public static class TypedContainers {
        private Map<String, Long> counts;
        private List<Long> pair;
        private Map<String, Map<String, Long>> nested;
        private Map<String, Object> raw;

        public Map<String, Long> getCounts() {
            return counts;
        }

        public void setCounts(final Map<String, Long> counts) {
            this.counts = counts;
        }

        public List<Long> getPair() {
            return pair;
        }

        public void setPair(final List<Long> pair) {
            this.pair = pair;
        }

        public Map<String, Map<String, Long>> getNested() {
            return nested;
        }

        public void setNested(final Map<String, Map<String, Long>> nested) {
            this.nested = nested;
        }

        public Map<String, Object> getRaw() {
            return raw;
        }

        public void setRaw(final Map<String, Object> raw) {
            this.raw = raw;
        }
    }

    public static class TypedContainersHolder {
        private List<TypedContainers> items;
        private TypedContainers single;

        public List<TypedContainers> getItems() {
            return items;
        }

        public void setItems(final List<TypedContainers> items) {
            this.items = items;
        }

        public TypedContainers getSingle() {
            return single;
        }

        public void setSingle(final TypedContainers single) {
            this.single = single;
        }
    }

    public static class RecordHolder {
        private List<VisitRecord> visits;

        public List<VisitRecord> getVisits() {
            return visits;
        }

        public void setVisits(final List<VisitRecord> visits) {
            this.visits = visits;
        }
    }

    public static class VisitContainers {
        private Set<Visit> visitSet;
        private Collection<Visit> visitColl;
        private List<Visit> visits;
        private Visit[] visitArray;

        public Set<Visit> getVisitSet() {
            return visitSet;
        }

        public void setVisitSet(final Set<Visit> visitSet) {
            this.visitSet = visitSet;
        }

        public Collection<Visit> getVisitColl() {
            return visitColl;
        }

        public void setVisitColl(final Collection<Visit> visitColl) {
            this.visitColl = visitColl;
        }

        public List<Visit> getVisits() {
            return visits;
        }

        public void setVisits(final List<Visit> visits) {
            this.visits = visits;
        }

        public Visit[] getVisitArray() {
            return visitArray;
        }

        public void setVisitArray(final Visit[] visitArray) {
            this.visitArray = visitArray;
        }
    }

    public static class Trip {
        private String name;
        private List<Visit> visits;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public List<Visit> getVisits() {
            return visits;
        }

        public void setVisits(final List<Visit> visits) {
            this.visits = visits;
        }
    }

    public static class TripHolder {
        private Trip trip;
        private List<Trip> trips;

        public Trip getTrip() {
            return trip;
        }

        public void setTrip(final Trip trip) {
            this.trip = trip;
        }

        public List<Trip> getTrips() {
            return trips;
        }

        public void setTrips(final List<Trip> trips) {
            this.trips = trips;
        }
    }

    public static class MapElementHolder {
        private List<Map<String, Object>> visits;
        private List<java.util.GregorianCalendar> calendars;

        public List<Map<String, Object>> getVisits() {
            return visits;
        }

        public void setVisits(final List<Map<String, Object>> visits) {
            this.visits = visits;
        }

        public List<java.util.GregorianCalendar> getCalendars() {
            return calendars;
        }

        public void setCalendars(final List<java.util.GregorianCalendar> calendars) {
            this.calendars = calendars;
        }
    }

    private static FieldList fixBqVisitFields() {
        return FieldList
                .of(Field.of("city", StandardSQLTypeName.STRING), Field.of("seen_at", StandardSQLTypeName.TIMESTAMP),
                        Field.of("blob", StandardSQLTypeName.BYTES), Field.newBuilder("loc", StandardSQLTypeName.STRUCT, fixBqLocFields()).build(),
                        Field.newBuilder("loc_map", StandardSQLTypeName.STRUCT, fixBqLocFields()).build(),
                        Field.newBuilder("counts", StandardSQLTypeName.STRUCT, Field.of("x", StandardSQLTypeName.INT64)).build(),
                        fixBqRepeatedField("codes", StandardSQLTypeName.INT64), Field
                                .newBuilder("stop", StandardSQLTypeName.STRUCT, Field.of("name", StandardSQLTypeName.STRING),
                                        fixBqRepeatedField("codes", StandardSQLTypeName.INT64))
                                .build());
    }

    // One element of a REPEATED STRUCT<fixBqVisitFields> column as the client decodes it: no schema at any level, a REPEATED
    // sub-field, and a STRUCT sub-field holding a REPEATED (REPEATED in STRUCT in REPEATED).
    private static FieldValue fixBqVisit(final String city) {
        return fixBqRecord(verifyCell(city), verifyCell("1718900000.123456"), verifyCell("AQID"), fixBqRecord(verifyCell("37.5"), verifyCell("-122.25")),
                fixBqRecord(verifyCell("1.5"), verifyCell("2.5")), fixBqRecord(verifyCell("11")), fixBqRepeated(verifyCell("1"), verifyCell("2")),
                fixBqRecord(verifyCell("s1"), fixBqRepeated(verifyCell("7"), verifyCell("8"))));
    }

    public static class FixBqPrimitives {
        private List<String> tags;
        private String[] tagArray;
        private Set<Long> nums;
        private Long[] numArray;
        private List<java.time.Instant> times;
        private java.time.Instant[] timeArray;
        private List<byte[]> blobs;
        private Set<java.sql.Time> slots;

        public List<String> getTags() {
            return tags;
        }

        public void setTags(final List<String> tags) {
            this.tags = tags;
        }

        public String[] getTagArray() {
            return tagArray;
        }

        public void setTagArray(final String[] tagArray) {
            this.tagArray = tagArray;
        }

        public Set<Long> getNums() {
            return nums;
        }

        public void setNums(final Set<Long> nums) {
            this.nums = nums;
        }

        public Long[] getNumArray() {
            return numArray;
        }

        public void setNumArray(final Long[] numArray) {
            this.numArray = numArray;
        }

        public List<java.time.Instant> getTimes() {
            return times;
        }

        public void setTimes(final List<java.time.Instant> times) {
            this.times = times;
        }

        public java.time.Instant[] getTimeArray() {
            return timeArray;
        }

        public void setTimeArray(final java.time.Instant[] timeArray) {
            this.timeArray = timeArray;
        }

        public List<byte[]> getBlobs() {
            return blobs;
        }

        public void setBlobs(final List<byte[]> blobs) {
            this.blobs = blobs;
        }

        public Set<java.sql.Time> getSlots() {
            return slots;
        }

        public void setSlots(final Set<java.sql.Time> slots) {
            this.slots = slots;
        }
    }

    public static class FixBqStop {
        private String name;
        private List<Long> codes;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public List<Long> getCodes() {
            return codes;
        }

        public void setCodes(final List<Long> codes) {
            this.codes = codes;
        }
    }

    public static class FixBqPlace {
        private String city;
        private FixBqLoc loc;
        private Map<String, Object> locMap;
        private Map<String, Long> counts;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }

        public FixBqLoc getLoc() {
            return loc;
        }

        public void setLoc(final FixBqLoc loc) {
            this.loc = loc;
        }

        public Map<String, Object> getLocMap() {
            return locMap;
        }

        public void setLocMap(final Map<String, Object> locMap) {
            this.locMap = locMap;
        }

        public Map<String, Long> getCounts() {
            return counts;
        }

        public void setCounts(final Map<String, Long> counts) {
            this.counts = counts;
        }
    }

    public static class FixBqVisit extends FixBqPlace {
        private java.time.Instant seenAt;
        private byte[] blob;
        private List<Long> codes;
        private FixBqStop stop;

        public java.time.Instant getSeenAt() {
            return seenAt;
        }

        public void setSeenAt(final java.time.Instant seenAt) {
            this.seenAt = seenAt;
        }

        public byte[] getBlob() {
            return blob;
        }

        public void setBlob(final byte[] blob) {
            this.blob = blob;
        }

        public List<Long> getCodes() {
            return codes;
        }

        public void setCodes(final List<Long> codes) {
            this.codes = codes;
        }

        public FixBqStop getStop() {
            return stop;
        }

        public void setStop(final FixBqStop stop) {
            this.stop = stop;
        }
    }

    public static class FixBqVisitHolder {
        private long id;
        private List<FixBqVisit> visits;
        private FixBqVisit[] visitArray;

        public long getId() {
            return id;
        }

        public void setId(final long id) {
            this.id = id;
        }

        public List<FixBqVisit> getVisits() {
            return visits;
        }

        public void setVisits(final List<FixBqVisit> visits) {
            this.visits = visits;
        }

        public FixBqVisit[] getVisitArray() {
            return visitArray;
        }

        public void setVisitArray(final FixBqVisit[] visitArray) {
            this.visitArray = visitArray;
        }
    }

    public static class FixBqPlaceHolder {
        private List<FixBqPlace> places;

        public List<FixBqPlace> getPlaces() {
            return places;
        }

        public void setPlaces(final List<FixBqPlace> places) {
            this.places = places;
        }
    }

    public static class FixBqRaw {
        private FieldValueList home;
        private FieldValueList tags;

        public FieldValueList getHome() {
            return home;
        }

        public void setHome(final FieldValueList home) {
            this.home = home;
        }

        public FieldValueList getTags() {
            return tags;
        }

        public void setTags(final FieldValueList tags) {
            this.tags = tags;
        }
    }

    @Entity
    public static class Counts extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    public static class Groups extends LinkedHashMap<String, Counts> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    public static class Attributes extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public record Totals(@JsonXmlField(type = COUNTS_CODEC) Counts value) {
    }

    public record Grouped(@JsonXmlField(type = "JSON<com.landawn.abacus.da.gcp.BigQueryStructuredMappingTest$Groups>") Groups value) {
    }

    public record WrappedCounts(@JsonXmlField(type = "java.util.Optional<" + COUNTS_CODEC + ">") Optional<Counts> value) {
    }

    public record NestedCounts(@JsonXmlField(type = "java.util.Optional<" + COUNTS_CODEC + ">[]") Optional<Counts>[] value) {
    }

    public record UntypedAttributes(@JsonXmlField(type = "JSON<com.landawn.abacus.da.gcp.BigQueryStructuredMappingTest$Attributes>") Attributes value) {
    }

    public record NestedWrapped(Optional<Optional<Object>>[] value) {
    }

    public record OnlyKey(String key) {
    }

    public record SelectedKeys(List<OnlyKey> value) {
    }

    public record PositionalStructs(List<List<String>> value) {
    }

    public record IterableStrings(List<Iterable<String>> value) {
    }

    public static class IterableHolder {
        private Iterable<Object> point;

        public Iterable<Object> getPoint() {
            return point;
        }

        public void setPoint(final Iterable<Object> point) {
            this.point = point;
        }
    }

    public static class LongIterableHolder {
        private Iterable<Long> point;

        public Iterable<Long> getPoint() {
            return point;
        }

        public void setPoint(final Iterable<Long> point) {
            this.point = point;
        }
    }

    public static class ListHolder {
        private List<Object> point;

        public List<Object> getPoint() {
            return point;
        }

        public void setPoint(final List<Object> point) {
            this.point = point;
        }
    }

    public static class IterablePoint implements Iterable<Object> {
        private String x;
        private Long y;

        public String getX() {
            return x;
        }

        public void setX(final String x) {
            this.x = x;
        }

        public Long getY() {
            return y;
        }

        public void setY(final Long y) {
            this.y = y;
        }

        @Override
        public Iterator<Object> iterator() {
            return List.<Object> of(x, y).iterator();
        }
    }

    public static class IterablePointHolder {
        private IterablePoint point;

        public IterablePoint getPoint() {
            return point;
        }

        public void setPoint(final IterablePoint point) {
            this.point = point;
        }
    }

    public static class IterableElements {
        private List<Iterable<Object>> point;
        private List<List<Object>> lists;
        private List<Map<String, Object>> maps;
        private List<Object> objects;

        public List<Iterable<Object>> getPoint() {
            return point;
        }

        public void setPoint(final List<Iterable<Object>> point) {
            this.point = point;
        }

        public List<List<Object>> getLists() {
            return lists;
        }

        public void setLists(final List<List<Object>> lists) {
            this.lists = lists;
        }

        public List<Map<String, Object>> getMaps() {
            return maps;
        }

        public void setMaps(final List<Map<String, Object>> maps) {
            this.maps = maps;
        }

        public List<Object> getObjects() {
            return objects;
        }

        public void setObjects(final List<Object> objects) {
            this.objects = objects;
        }
    }

    public static class PlanPeriod {
        private String name;
        private Instant at;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Instant getAt() {
            return at;
        }

        public void setAt(final Instant at) {
            this.at = at;
        }
    }

    public static class PlanHolder {
        private List<PlanPeriod> periods;
        private PlanPeriod[] history;

        public List<PlanPeriod> getPeriods() {
            return periods;
        }

        public void setPeriods(final List<PlanPeriod> periods) {
            this.periods = periods;
        }

        public PlanPeriod[] getHistory() {
            return history;
        }

        public void setHistory(final PlanPeriod[] history) {
            this.history = history;
        }
    }

    public static class PlanItem {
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
    }

    public static class SimplePlanOrder {
        private String id;
        private List<PlanItem> items;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public List<PlanItem> getItems() {
            return items;
        }

        public void setItems(final List<PlanItem> items) {
            this.items = items;
        }
    }

    public static class PlanCustomer {
        private String name;
        private Long age;
        private List<PlanItem> items;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public Long getAge() {
            return age;
        }

        public void setAge(final Long age) {
            this.age = age;
        }

        public List<PlanItem> getItems() {
            return items;
        }

        public void setItems(final List<PlanItem> items) {
            this.items = items;
        }
    }

    public static class PlanOrder {
        private String id;
        private PlanCustomer customer;
        private FixBq2Box<Long> box;
        private List<PlanItem> items;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public PlanCustomer getCustomer() {
            return customer;
        }

        public void setCustomer(final PlanCustomer customer) {
            this.customer = customer;
        }

        public FixBq2Box<Long> getBox() {
            return box;
        }

        public void setBox(final FixBq2Box<Long> box) {
            this.box = box;
        }

        public List<PlanItem> getItems() {
            return items;
        }

        public void setItems(final List<PlanItem> items) {
            this.items = items;
        }
    }

    public static class EncodedDottedBean {
        private String city;
        private Optional<String> tag;
        private FixBqLoc loc;

        public String getCity() {
            return city;
        }

        public void setCity(final String city) {
            this.city = city;
        }

        public Optional<String> getTag() {
            return tag;
        }

        public void setTag(final Optional<String> tag) {
            this.tag = tag;
        }

        public FixBqLoc getLoc() {
            return loc;
        }

        public void setLoc(final FixBqLoc loc) {
            this.loc = loc;
        }
    }

    public record EncodedBeanHolder(EncodedDottedBean entry) {
    }

    @Entity
    public static class ReadOnlyShadowBean {
        @com.landawn.abacus.annotation.Column(name = "UPC")
        private String first;

        public String getFirst() {
            return first;
        }

        public void setFirst(final String first) {
            this.first = first;
        }

        public String getUpc() {
            return null;
        }
    }

    public record ReadOnlyShadowHolder(ReadOnlyShadowBean entry) {
    }

    public static class RawAndVirtualBean {
        @JsonXmlField(isJsonRawValue = true)
        private String raw;
        @JsonXmlField(name = "annotated_plain")
        private String annotatedPlain;
        private String repeatedRaw;
        private String backingVirtual;

        public String getRaw() {
            return raw;
        }

        public void setRaw(final String raw) {
            this.raw = raw;
        }

        public String getAnnotatedPlain() {
            return annotatedPlain;
        }

        public void setAnnotatedPlain(final String annotatedPlain) {
            this.annotatedPlain = annotatedPlain;
        }

        public String getRepeatedRaw() {
            return repeatedRaw;
        }

        public void setRepeatedRaw(final String repeatedRaw) {
            this.repeatedRaw = repeatedRaw;
        }

        public String getVirtualText() {
            return backingVirtual;
        }

        public void setVirtualText(final String value) {
            this.backingVirtual = value;
        }
    }

    @Entity
    public static class LongKeyObjMap extends LinkedHashMap<Long, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    public static class EntityStrMap extends LinkedHashMap<String, String> {
        private static final long serialVersionUID = 1L;
    }

    public record EntityMapHolder(@JsonXmlField(type = "JSON<com.landawn.abacus.da.gcp.BigQueryStructuredMappingTest$LongKeyObjMap>") LongKeyObjMap objMap,
            @JsonXmlField(type = "JSON<com.landawn.abacus.da.gcp.BigQueryStructuredMappingTest$Counts>") Counts countsMap,
            @JsonXmlField(type = "JSON<com.landawn.abacus.da.gcp.BigQueryStructuredMappingTest$EntityStrMap>") EntityStrMap strMap) {
    }

    public record NestedEntityMapHolder(@JsonXmlField(type = "JSON<java.util.LinkedHashMap<String, JSON>>") LinkedHashMap<String, Map<String, Object>> nested,
            @JsonXmlField(type = "JSON<com.landawn.abacus.da.gcp.BigQueryStructuredMappingTest$Counts>[]") Counts[] byKey,
            @JsonXmlField(type = "java.util.Optional<JSON<com.landawn.abacus.da.gcp.BigQueryStructuredMappingTest$Counts>>[]") Optional<Counts>[] optByKey,
            @JsonXmlField(type = "com.landawn.abacus.util.Holder<JSON<com.landawn.abacus.da.gcp.BigQueryStructuredMappingTest$Counts>>[]") com.landawn.abacus.util.Holder<Counts>[] holderByKey) {
    }

    public record ByteStructVariants(byte[] oneBytes, byte[] oneInt, byte[] twoBytes, List<byte[]> repeatedBytes, List<int[]> repeatedIntArrays) {
    }

    public record NoSubFieldTargets(Map<String, Boolean> boolMap, FixBq2Box<Long> box, List<Long>[] listArr, String rawText) {
    }

    public record QueueStructHolder(ArrayBlockingQueue<Boolean> queue) {
    }

    public record IterableStructHolder(List<Iterable<Long>> items) {
    }

    public record LongMapHolder(Map<String, Long> m) {
    }

    public record NonBeanStructRow(String val, Comparable<String>[] comparables) {
    }

    public record ComparableBox<T extends Comparable<T>>(T value) implements Comparable<ComparableBox<T>> {
        @Override
        public int compareTo(final ComparableBox<T> other) {
            return value.compareTo(other.value);
        }
    }

    @SuppressWarnings("rawtypes")
    public record ImmutableEdgeRecord(ComparableBox<Long> comp, Visit visit, Optional rawOpt, Optional<Long> optLong) {
    }

    public record OuterElementCases(Map<String, Optional<List<Long>>> optLists, Map<String, StringBuilder> builders, Map<String, Optional<String>> optStrings,
            Map<String, Optional<List<String>>> optRepLists, Map<String, Optional<Integer>> optInts) {
    }

    public record PlainVisitStructHolder(Visit visit) {
    }

    public record StringMapHolder(Map<String, String> m) {
    }

    public record PathArrayHolder(Path[] paths) {
    }

    public record TsStringBean(String t) {
    }

    public record NeedsEncodedBranches(Map<String, ByteBuffer> bufMap, Map<String, double[]> primArrMap, List<Long> nestedIntList,
            Map<String, Instant> nonTsInstants, TsStringBean tsAsStr) {
    }

    public record CloudDateListHolder(List<com.google.cloud.Date> dates) {
    }

    public record RepeatedPrimitiveEncodedBean(int[] nums, Long j) {
    }

    public record EncodedEdgeTargets(List<Instant> tsList, List<Long> intList, Optional<Map<String, String>> nullMap, Map<String, List<ByteBuffer>> bufLists,
            RepeatedPrimitiveEncodedBean repPrimBean) {
    }

    public record RepeatedIntListHolder(List<List<Long>> rows) {
    }

    public record NestedMapStructHolder(Map<String, Map<String, Long>> nested) {
    }
}
