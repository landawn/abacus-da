package com.landawn.abacus.da.mongodb;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.TimeZone;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.bson.BsonString;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.mockito.ArgumentCaptor;

import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.MutableInt;
import com.landawn.abacus.util.Pair;
import com.landawn.abacus.util.Triple;
import com.landawn.abacus.util.u.Optional;
import com.mongodb.MongoException;
import com.mongodb.client.AggregateIterable;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.model.CountOptions;
import com.mongodb.client.model.EstimatedDocumentCountOptions;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Projections;

public class MongoCollectionQueryTest extends MongoCollectionExecutorTestSupport {

    private static final Bson FILTER = Filters.eq("k", 1);
    private static final Document EMPTY_FILTER = new Document();
    private static final Bson SINGLE_PROJECTION = new Document("v", 1).append("_id", 0);
    private static final Bson EXCLUDE_ID = new Document("_id", 0);
    private static final Binary BIN_1 = new Binary(new byte[] { 1, 2 });
    private static final Binary BIN_4 = new Binary(new byte[] { 4 });
    private static final ObjectId OID_1 = new ObjectId("507f1f77bcf86cd799439011");
    private static final ObjectId OID_2 = new ObjectId("507f1f77bcf86cd799439022");

    private static final List<List<Document>> PARITY_ROW_SETS = List.of(List.of(),
            List.of(new Document("a", 1).append("b", 2), new Document("b", 3).append("c", 4)), List.of(new Document()),
            List.of(new Document(), new Document("a", 1)), List.of(new Document("a", 1), new Document()),
            List.of(new Document("a", new Document("b", 1)), new Document("a", 5)),
            List.of(new Document("_id", 1).append("a", new Document("x", 1)).append("t", List.of(1, 2))), List.of(new Document("a", null)));

    private static final List<List<String>> PARITY_NAME_SETS = Arrays.asList(null, List.of(), List.of("a"), List.of("a", "x"), List.of("a.b"),
            List.of("b", "a"));

    // ---- exists, count, estimatedDocumentCount ----

    @Test
    public void testExistsWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        when(mockCollection.countDocuments(any(), any(CountOptions.class))).thenReturn(1L);

        assertTrue(executor.exists(objectId));
    }

    @Test
    public void testExistsWithObjectId() {
        when(mockCollection.countDocuments(any(), any(CountOptions.class))).thenReturn(0L);

        assertFalse(executor.exists(new ObjectId()));
    }

    @Test
    public void testExistsWithBsonFilter() {
        final Document filter = new Document("name", "test");
        when(mockCollection.countDocuments(any(), any(CountOptions.class))).thenReturn(1L);

        assertTrue(executor.exists(filter));
    }

    @Test
    public void testZeroCountUsesEmptyResultFilterAndExistsUsesIsolatedLimitOne() {
        final Bson filter = Filters.eq("status", "active");
        stubFindRows(List.of());

        assertTrue(executor.list(filter, 0, 0, Document.class).isEmpty());
        verify(mockCollection).find(same(MongoCollectionSupport.EMPTY_RESULT_FILTER));

        when(mockCollection.countDocuments(eq(filter), any(CountOptions.class))).thenAnswer(inv -> {
            final CountOptions options = inv.getArgument(1);
            assertEquals(1, options.getLimit());
            assertEquals(0, options.getSkip());
            options.skip(1);
            return 1L;
        });
        assertTrue(executor.exists(filter));
        assertTrue(executor.exists(filter));
    }

    @Test
    public void testCount() {
        when(mockCollection.countDocuments()).thenReturn(100L);
        assertEquals(100L, executor.count());
    }

    @Test
    public void testCountWithFilter() {
        final Document filter = new Document("status", "active");
        when(mockCollection.countDocuments(filter)).thenReturn(50L);
        assertEquals(50L, executor.count(filter));
    }

    @Test
    public void testCountWithFilterAndOptions() {
        final Document filter = new Document("status", "active");
        final CountOptions options = new CountOptions().limit(10);
        when(mockCollection.countDocuments(filter, options)).thenReturn(10L);
        assertEquals(10L, executor.count(filter, options));
    }

    @Test
    public void testCountWithFilterAndNullOptions() {
        final Document filter = new Document("a", 1);
        when(mockCollection.countDocuments(any(Bson.class))).thenReturn(5L);
        assertEquals(5L, executor.count(filter, null));
    }

    @Test
    public void testEstimatedDocumentCount() {
        when(mockCollection.estimatedDocumentCount()).thenReturn(1000L);
        assertEquals(1000L, executor.estimatedDocumentCount());
    }

    @Test
    public void testEstimatedDocumentCountWithOptions() {
        final EstimatedDocumentCountOptions options = new EstimatedDocumentCountOptions();
        when(mockCollection.estimatedDocumentCount(options)).thenReturn(1000L);
        assertEquals(1000L, executor.estimatedDocumentCount(options));
    }

    @Test
    public void testEstimatedDocumentCountWithNullOptionsUsesDefaults() {
        when(mockCollection.estimatedDocumentCount()).thenReturn(42L);

        assertEquals(42L, executor.estimatedDocumentCount((EstimatedDocumentCountOptions) null));
        verify(mockCollection).estimatedDocumentCount();
    }

    // ---- get, gett ----

    @Test
    public void testGetWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        when(mockFindIterable.first()).thenReturn(new Document("_id", new ObjectId(objectId)));

        assertTrue(executor.get(objectId).isPresent());
    }

    @Test
    public void testGetWithObjectId() {
        when(mockFindIterable.first()).thenReturn(null);

        assertFalse(executor.get(new ObjectId()).isPresent());
    }

    @Test
    public void testGetWithStringObjectIdAndRowType() {
        final String objectId = "507f1f77bcf86cd799439011";
        when(mockFindIterable.first()).thenReturn(new Document("_id", new ObjectId(objectId)).append("name", "test"));

        assertTrue(executor.get(objectId, TestEntity.class).isPresent());
    }

    @Test
    public void testGetWithSelectPropNamesAndRowType() {
        final String objectId = "507f1f77bcf86cd799439011";
        when(mockFindIterable.first()).thenReturn(new Document("_id", new ObjectId(objectId)).append("name", "test"));

        assertTrue(executor.get(objectId, Arrays.asList("name"), TestEntity.class).isPresent());
    }

    @Test
    public void testGettWithStringObjectId() {
        final String objectId = "507f1f77bcf86cd799439011";
        when(mockFindIterable.first()).thenReturn(new Document("_id", new ObjectId(objectId)));

        assertNotNull(executor.gett(objectId));
    }

    @Test
    public void testGettWithObjectId() {
        when(mockFindIterable.first()).thenReturn(null);

        assertNull(executor.gett(new ObjectId()));
    }

    @Test
    public void testGettWithSelectPropNamesAndRowType() {
        final String objectId = "507f1f77bcf86cd799439011";
        when(mockFindIterable.first()).thenReturn(new Document("_id", new ObjectId(objectId)).append("name", "test"));

        assertNotNull(executor.gett(objectId, Arrays.asList("name"), TestEntity.class));
    }

    // ---- findFirst ----

    @Test
    public void testFindFirst() {
        final Document filter = new Document("name", "test");
        when(mockFindIterable.first()).thenReturn(new Document("name", "test"));

        assertTrue(executor.findFirst(filter).isPresent());
    }

    @Test
    public void testFindFirstWithRowType() {
        final Document filter = new Document("name", "test");
        when(mockFindIterable.first()).thenReturn(new Document("name", "test"));

        assertTrue(executor.findFirst(filter, Document.class).isPresent());
    }

    @Test
    public void testFindFirstWithEmptyDocumentRowTypeReturnsDocument() {
        when(mockFindIterable.first()).thenReturn(new Document());

        final Optional<Document> result = executor.findFirst(new Document("active", true), Document.class);
        assertTrue(result.isPresent());
        assertTrue(result.get().isEmpty());
    }

    @Test
    public void testFindFirstWithScalarRowTypeSkipsEmptyDocument() {
        when(mockFindIterable.first()).thenReturn(new Document());

        assertFalse(executor.findFirst(new Document("active", true), Integer.class).isPresent());
    }

    @Test
    public void testFindFirstSingleScalarProjectionDoesNotFallBackToObjectId() {
        when(mockFindIterable.first()).thenReturn(new Document("_id", new ObjectId()));

        assertFalse(executor.findFirst(Arrays.asList("name"), new Document("active", true), String.class).isPresent());
    }

    @Test
    public void testFindFirstSingleDottedScalarProjectionReadsNestedValue() {
        when(mockFindIterable.first()).thenReturn(new Document("_id", new ObjectId()).append("address", new Document("city", "Paris")));

        final Optional<String> result = executor.findFirst(Arrays.asList("address.city"), new Document("active", true), String.class);
        assertTrue(result.isPresent());
        assertEquals("Paris", result.get());
    }

    @Test
    public void testFindFirstSingleProjectionObjectRowTypeReturnsRawDocument() {
        final Document doc = new Document("_id", new ObjectId()).append("email", "a@b.c");
        when(mockFindIterable.first()).thenReturn(doc);

        final Optional<Object> result = executor.findFirst(Arrays.asList("email"), new Document("active", true), Object.class);
        assertTrue(result.isPresent());
        assertSame(doc, result.get());
    }

    @Test
    public void testFindFirstWithSelectFilterSortAndClassEmpty() {
        when(mockFindIterable.first()).thenReturn(null);

        assertFalse(executor.findFirst(Arrays.asList("a"), new Document(), new Document(), Document.class).isPresent());
    }

    @Test
    public void testFindFirstWithProjectionFilterSortClassFoundAndEmpty() {
        final Bson projection = Projections.include("name");
        final Document filter = new Document("id", 1);
        final Document sort = new Document("name", 1);

        when(mockFindIterable.first()).thenReturn(new Document("name", "x"));
        assertTrue(executor.findFirst(projection, filter, sort, Document.class).isPresent());

        when(mockFindIterable.first()).thenReturn(null);
        assertFalse(executor.findFirst(projection, filter, sort, Document.class).isPresent());
    }

    @Test
    public void testFindFirstBsonProjectionObjectRowTypeReturnsRawDocument() {
        final Document doc = new Document("_id", new ObjectId()).append("email", "a@b.c").append("name", "John");
        when(mockFindIterable.first()).thenReturn(doc);

        final Optional<Object> result = executor.findFirst(new Document("email", 1), new Document("active", true), null, Object.class);
        assertTrue(result.isPresent());
        assertSame(doc, result.get());
    }

    // ---- list ----

    @Test
    public void testList() {
        stubFindRows(Arrays.asList(new Document("id", 1), new Document("id", 2)));
        assertEquals(2, executor.list(new Document("status", "active")).size());
    }

    @Test
    public void testListWithRowType() {
        stubFindRows(Arrays.asList(new Document("id", 1), new Document("id", 2)));
        assertEquals(2, executor.list(new Document("status", "active"), Document.class).size());
    }

    @Test
    public void testListWithSelectPropNamesAndFilter() {
        stubFindRows(Arrays.asList(new Document("name", "a"), new Document("name", "b")));
        assertEquals(2, executor.list(Arrays.asList("name"), new Document("status", "active"), Document.class).size());
    }

    @Test
    public void testListWithSelectPropNamesFilterOffsetCount() {
        stubFindRows(Arrays.asList(new Document("name", "a")));
        assertEquals(1, executor.list(Arrays.asList("name"), new Document("status", "active"), 0, 10, Document.class).size());
    }

    @Test
    public void testListWithSelectPropNamesFilterAndSort() {
        stubFindRows(Arrays.asList(new Document("name", "a")));
        assertEquals(1, executor.list(Arrays.asList("name"), new Document("status", "active"), new Document("name", 1), Document.class).size());
    }

    @Test
    public void testListWithSelectPropNamesFilterSortOffsetCount() {
        stubFindRows(Arrays.asList(new Document("name", "a")));
        assertEquals(1, executor.list(Arrays.asList("name"), new Document("status", "active"), new Document("name", 1), 0, 10, Document.class).size());
    }

    @Test
    public void testListWithBsonProjectionFilterAndSort() {
        stubFindRows(Arrays.asList(new Document("name", "a")));
        assertEquals(1, executor.list(Projections.include("name"), new Document("status", "active"), new Document("name", 1), Document.class).size());
    }

    @Test
    public void testListWithBsonProjectionFilterSortOffsetCount() {
        stubFindRows(Arrays.asList(new Document("name", "a")));
        assertEquals(1, executor.list(Projections.include("name"), new Document("status", "active"), new Document("name", 1), 0, 10, Document.class).size());
    }

    @Test
    public void testListPaginationBoundaries() {
        final Document filter = new Document("status", "active");
        assertThrows(IllegalArgumentException.class, () -> executor.list(filter, -1, 10, Document.class));
        assertThrows(IllegalArgumentException.class, () -> executor.list(filter, 0, -1, Document.class));

        stubFindRows(List.of());
        executor.list(filter, 5, 10, Document.class);
        verify(mockFindIterable).skip(5);
        verify(mockFindIterable).limit(10);

        stubFindRows(List.of());
        executor.list(filter, 0, Integer.MAX_VALUE, Document.class);
        verify(mockFindIterable, never()).limit(Integer.MAX_VALUE);
    }

    @Test
    public void testListWithZeroCountReturnsEmptyAndDoesNotUseLimitZero() {
        final Document filter = new Document("status", "active");
        final ArgumentCaptor<Bson> findCaptor = ArgumentCaptor.forClass(Bson.class);
        stubFindRows(List.of());

        final List<Document> result = executor.list(filter, 0, 0, Document.class);

        assertTrue(result.isEmpty());
        verify(mockCollection).find(findCaptor.capture());
        assertEquals(MongoCollectionSupport.EMPTY_RESULT_FILTER, findCaptor.getValue());
        verify(mockFindIterable, never()).limit(0);
    }

    @Test
    public void testListSingleDottedProjectionReadsNestedScalarValue() {
        stubFindRows(Arrays.asList(new Document("_id", new ObjectId()).append("address", new Document("city", "Berlin"))));

        assertEquals(Arrays.asList("Berlin"), executor.list(Arrays.asList("address.city"), new Document("active", true), String.class));
    }

    @Test
    public void testListSingleMissingProjectionDoesNotReturnImplicitId() {
        stubFindRows(Arrays.asList(new Document("_id", new ObjectId())));

        assertEquals(Arrays.asList((String) null), executor.list(Arrays.asList("nickname"), new Document("active", true), String.class));
    }

    @Test
    public void testListSingleProjectionPreservesRawDocumentForDocumentSupertypes() {
        final Document row = new Document("name", "alice");
        stubFindRows(Arrays.asList(row));

        assertSame(row, executor.list(Arrays.asList("name"), new Document("active", true), Object.class).get(0));
        assertSame(row, executor.list(Arrays.asList("name"), new Document("active", true), Bson.class).get(0));
    }

    @Test
    public void testListSingleScalarProjectionStreamsRowsInOrderWithNullsAndClosesCursor() {
        final List<MongoIterableStubs.ListCursor<?>> cursors = MongoIterableStubs.stubRows(mockFindIterable,
                Arrays.asList(new Document("a", 1), new Document("_id", 9), new Document("a", null), new Document("a", 2L)));

        final List<Long> values = executor.list(Arrays.asList("a"), new Document(), Long.class);

        assertAll(() -> assertEquals(Arrays.asList(1L, null, null, 2L), values), () -> assertEquals(Long.class, values.get(0).getClass()),
                () -> assertTrue(cursors.get(0).isClosed()), () -> verify(mockFindIterable, never()).into(any()), () -> values.add(3L), () -> {
                    MongoIterableStubs.stubRows(mockFindIterable,
                            Arrays.asList(new Document("address", new Document("city", "Berlin")), new Document("_id", 1), new Document("address", null)));
                    assertEquals(Arrays.asList("Berlin", null, null), executor.list(Arrays.asList("address.city"), new Document(), String.class));
                }, () -> {
                    MongoIterableStubs.stubRows(mockFindIterable, List.of());
                    assertEquals(List.of(), executor.list(Arrays.asList("a"), new Document(), Long.class));
                });
    }

    @Test
    public void testListSingleScalarProjectionConversionFailureDrainsAndClosesCursor() {
        final List<MongoIterableStubs.ListCursor<?>> cursors = MongoIterableStubs.stubRows(mockFindIterable,
                Arrays.asList(new Document("a", "x"), new Document("a", 1), new Document("a", 2)));

        assertThrows(NumberFormatException.class, () -> executor.list(Arrays.asList("a"), new Document(), Integer.class));
        assertAll(() -> assertTrue(cursors.get(0).isClosed()), () -> assertEquals(3, cursors.get(0).rowsRead()));

        final List<MongoIterableStubs.ListCursor<?>> failing = MongoIterableStubs.stubRows(mockFindIterable,
                Arrays.asList(new Document("a", "x"), MongoIterableStubs.CURSOR_FAILURE));

        assertThrows(MongoException.class, () -> executor.list(Arrays.asList("a"), new Document(), Integer.class));
        assertTrue(failing.get(0).isClosed());
    }

    @Test
    public void testListReadsArrayAndCollectionRowTypesFromTheSoleField() {
        final Document row = new Document("_id", 7).append("tags", Arrays.asList("x", "y"));
        stubFindRows(Arrays.asList(row));
        when(mockFindIterable.first()).thenReturn(row);

        assertAll(() -> assertArrayEquals(new Object[] { "x", "y" }, executor.list(FILTER, Object[].class).get(0)),
                () -> assertEquals(Arrays.asList("x", "y"), executor.list(FILTER, List.class).get(0)),
                () -> assertEquals(Arrays.asList("x", "y"), executor.list(List.of("tags"), FILTER, List.class).get(0)),
                () -> assertEquals(Arrays.asList("x", "y"), executor.list(Projections.include("tags"), FILTER, null, List.class).get(0)));
    }

    @Test
    public void testListRejectsMultiFieldDocumentsForArrayRowTypesWhileFindFirstAndStreamArePositional() {
        final Document row = new Document("_id", 7).append("a", 1).append("b", 2);
        stubFindRows(Arrays.asList(row));
        when(mockFindIterable.first()).thenReturn(row);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> executor.list(FILTER, Object[].class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.list(FILTER, List.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.list(FILTER, Integer.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> executor.list(Projections.include("a", "b"), FILTER, null, List.class)),
                () -> assertArrayEquals(new Object[] { 7, 1, 2 }, executor.findFirst(FILTER, Object[].class).orElseThrow()),
                () -> assertEquals(Arrays.asList(7, 1, 2), executor.findFirst(Projections.include("a", "b"), FILTER, null, List.class).orElseThrow()),
                () -> assertArrayEquals(new Object[] { 7, 1, 2 }, executor.stream(FILTER, Object[].class).first().orElseThrow()),
                () -> assertEquals(Arrays.asList(7, 1, 2), executor.stream(FILTER, List.class).first().orElseThrow()));
    }

    @Test
    public void testListObjectArrayRowTypeReadsIdOnlyDocumentsAsToListDoes() {
        final ObjectId id1 = new ObjectId();
        final ObjectId id2 = new ObjectId();

        stubFindRows(Arrays.asList(new Document("_id", id1), new Document("_id", id2).append("a", 5)));
        final List<Object[]> mixed = executor.list(List.of("a"), FILTER, Object[].class);

        stubFindRows(Arrays.asList(new Document("_id", id1), new Document("_id", id2)));
        final List<Object[]> idOnly = executor.list(List.of("a"), FILTER, Object[].class);

        assertAll(() -> assertNull(mixed.get(0)), () -> assertArrayEquals(new Object[] { 5 }, mixed.get(1)),
                () -> assertArrayEquals(new Object[] { id1 }, idOnly.get(0)), () -> assertArrayEquals(new Object[] { id2 }, idOnly.get(1)));
    }

    // ---- query (Dataset) ----

    @Test
    public void testQueryOverloads() {
        final Document filter = new Document("status", "active");
        stubFindRows(Arrays.asList(new Document("id", 1), new Document("id", 2)));

        assertNotNull(executor.query(filter));
        assertNotNull(executor.query(filter, Document.class));
        assertNotNull(executor.query(filter, 0, 10, Document.class));
        assertNotNull(executor.query(Arrays.asList("id"), filter, Document.class));
        assertNotNull(executor.query(Projections.include("name"), filter, new Document("name", 1), Document.class));
    }

    @Test
    public void testDottedSelectNameCheckToleratesNullNames() {
        stubFindRows(Arrays.asList(new Document("_id", 1).append("address", new Document("city", "Paris"))));

        assertThrows(IllegalArgumentException.class, () -> executor.query(Arrays.asList(null, "address.city"), new Document(), Map.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query(Arrays.asList("address.city", null), new Document(), Map.class));
        assertThrows(IllegalArgumentException.class, () -> executor.query(Arrays.asList("name", null), new Document(), Map.class));
    }

    @Test
    public void testQueryWithDottedSelectPropNameFillsNestedColumn() {
        stubFindRows(Arrays.asList(new Document("_id", 1).append("name", "n1").append("address", new Document("city", "Paris")),
                new Document("_id", 2).append("name", "n2")));

        final Dataset mapRows = executor.query(Arrays.asList("name", "address.city"), new Document(), Map.class);
        assertEquals(Arrays.asList("name", "address.city"), mapRows.columnNames());
        assertEquals(Arrays.asList("n1", "n2"), mapRows.getColumn("name"));
        assertEquals(Arrays.asList("Paris", null), mapRows.getColumn("address.city"));

        final Dataset beanRows = executor.query(Arrays.asList("name", "address.city"), new Document(), null, 0, 10, DottedRow.class);
        assertEquals(Arrays.asList("name", "address.city"), beanRows.columnNames());
        assertEquals(Arrays.asList("n1", "n2"), beanRows.getColumn("name"));
        assertEquals(Arrays.asList("Paris", null), beanRows.getColumn("address.city"));

        final Dataset documentRows = executor.query(Arrays.asList("address.city"), new Document(), 0, 10, Document.class);
        assertEquals(Arrays.asList("Paris", null), documentRows.getColumn("address.city"));
    }

    @Test
    public void testQueryWithDottedSelectPropNameEmptyAndArrayResults() {
        stubFindRows(Collections.emptyList());
        assertEquals(0, executor.query(Arrays.asList("name", "address.city"), new Document(), Map.class).size());

        // Documents without any field name no column of the Dataset.
        stubFindRows(Arrays.asList(new Document(), new Document()));
        assertThrows(IllegalArgumentException.class, () -> executor.query(Projections.excludeId(), new Document(), null, Map.class));

        stubFindRows(Arrays.asList(new Document("_id", 1).append("items", Arrays.asList(new Document("sku", "a")))));
        assertThrows(ClassCastException.class, () -> executor.query(Arrays.asList("items.sku"), new Document(), Map.class));
    }

    @Test
    public void testQueryDottedSelectNamesOnEveryOverloadKeepOrderAndRawNestedValues() {
        stubFindRows(Arrays.asList(new Document("_id", 1).append("name", "n1").append("address", new Document("city", "Paris").append("zip", 75001)),
                new Document("_id", 2).append("name", "n2"), new Document("_id", 3).append("name", "n3").append("address", new Document("city", null)),
                new Document("_id", 4).append("name", "n4").append("address", null)));
        final List<String> names = Arrays.asList("address.zip", "name", "address.city");
        final Bson sort = new Document("_id", 1);

        for (final Class<?> rowType : Arrays.asList(Map.class, LinkedHashMap.class, Document.class, DottedRow.class)) {
            for (final Dataset ds : Arrays.asList(executor.query(names, new Document(), rowType), executor.query(names, new Document(), 1, 3, rowType),
                    executor.query(names, new Document(), sort, rowType), executor.query(names, new Document(), sort, 1, 3, rowType))) {
                assertEquals(names, ds.columnNames(), rowType.getName());
                assertEquals(Arrays.asList("n1", "n2", "n3", "n4"), ds.getColumn("name"), rowType.getName());
                assertEquals(Arrays.asList(75001, null, null, null), ds.getColumn("address.zip"), rowType.getName());
                assertEquals(Arrays.asList("Paris", null, null, null), ds.getColumn("address.city"), rowType.getName());
                assertFalse(ds.isFrozen());
            }
        }

        final Dataset withId = executor.query(new LinkedHashSet<>(Arrays.asList("_id", "address.city")), new Document(), Map.class);
        assertEquals(Arrays.asList("_id", "address.city"), withId.columnNames());
        assertEquals(Arrays.asList(1, 2, 3, 4), withId.getColumn("_id"));
        assertEquals(Arrays.asList("Paris", null, null, null), withId.getColumn("address.city"));
    }

    @Test
    public void testQueryDottedSelectNameThroughArrayFailsOnEveryOverload() {
        stubFindRows(Arrays.asList(new Document("_id", 1).append("name", "n1").append("address", new Document("city", "Paris")),
                new Document("_id", 2).append("name", "n2").append("address", Arrays.asList(new Document("city", "Rome")))));
        final List<String> names = Arrays.asList("name", "address.city");
        final Bson sort = new Document("_id", 1);

        assertThrows(ClassCastException.class, () -> executor.query(names, new Document(), Map.class));
        assertThrows(ClassCastException.class, () -> executor.query(names, new Document(), 0, 5, Document.class));
        assertThrows(ClassCastException.class, () -> executor.query(names, new Document(), sort, DottedRowWithoutAddress.class));
        assertThrows(ClassCastException.class, () -> executor.query(names, new Document(), sort, 0, 5, Map.class));

        final Dataset plain = executor.query(Arrays.asList("name", "address"), new Document(), Map.class);
        assertEquals(Arrays.asList("n1", "n2"), plain.getColumn("name"));
        assertEquals(Arrays.asList(new Document("city", "Rome")), plain.getColumn("address").get(1));
    }

    @Test
    public void testQueryDottedSelectNamesResultStaysMutableAndKeepsDeepPathsAndPlainColumns() {
        stubFindRows(Arrays.asList(
                new Document("_id", 1).append("name", "n1")
                        .append("a", new Document("b", new Document("c", 7)))
                        .append("address", new Document("city", "Paris")),
                new Document("_id", 2).append("name", "n2").append("a", new Document("b", new Document()))));

        final Dataset ds = executor.query(Arrays.asList("a.b.c", "name", "address.city"), new Document(), Map.class);

        assertAll(() -> assertEquals(Arrays.asList("a.b.c", "name", "address.city"), ds.columnNames()), () -> assertEquals(2, ds.size()),
                () -> assertEquals(Arrays.asList(7, null), ds.getColumn("a.b.c")), () -> assertEquals(Arrays.asList("n1", "n2"), ds.getColumn("name")),
                () -> assertEquals(Arrays.asList("Paris", null), ds.getColumn("address.city")), () -> assertFalse(ds.isFrozen()));

        stubFindRows(Arrays.asList(new Document("_id", 1).append("a", new Document("b", 8))));
        assertThrows(ClassCastException.class, () -> executor.query(Arrays.asList("a.b.c"), new Document(), Map.class).getColumn("a.b.c"));

        stubFindRows(Arrays.asList(new Document("_id", 1).append("name", "n1").append("a", new Document("b", new Document("c", 7)))));
        final Dataset single = executor.query(Arrays.asList("a.b.c", "name"), new Document(), Map.class);
        assertEquals(Arrays.asList(7), single.getColumn("a.b.c"));

        single.set(0, single.getColumnIndex("a.b.c"), 9);
        single.set(0, single.getColumnIndex("name"), "renamed");
        assertAll(() -> assertEquals(Arrays.asList(9), single.getColumn("a.b.c")), () -> assertEquals(Arrays.asList("renamed"), single.getColumn("name")));
    }

    @Test
    public void testReadDatasetSingleColumnFastPathWrapsUnconvertibleValuesAsIllegalArgumentException() {
        final Bson filter = Filters.empty();

        stubFindRows(List.of(new Document("_id", 1).append("payload", "not-binary")));
        final IllegalArgumentException binEx = assertThrows(IllegalArgumentException.class, () -> executor.query(List.of("payload"), filter, Binary.class));
        assertTrue(binEx.getMessage().contains("Binary"), binEx.getMessage());

        stubFindRows(List.of(new Document("_id", 1).append("tz", "Not/A_Real_Zone")));
        final IllegalArgumentException tzEx = assertThrows(IllegalArgumentException.class, () -> executor.query(List.of("tz"), filter, TimeZone.class));
        assertTrue(tzEx.getMessage().contains("Not/A_Real_Zone") || tzEx.getMessage().contains("tz"), tzEx.getMessage());
    }

    @Test
    public void testReadDatasetDottedColumnsConvertsBoundMapSubclassValues() {
        final Bson filter = Filters.empty();
        stubFindRows(List.of(new Document("meta", new Document("count", "42")), new Document("meta", new Document("count", 9))));

        final Dataset ds = executor.query(List.of("meta.count"), filter, LongMap.class);
        assertEquals(List.of("meta.count"), ds.columnNames());
        assertEquals(42L, (Long) ds.get(0, 0));
        assertEquals(9L, (Long) ds.get(1, 0));
    }

    @Test
    public void testDocumentAndMapRowsSelectedNamesMatchExtractData() {
        for (final Class<?> rowType : List.of(Document.class, Map.class)) {
            for (final List<String> names : PARITY_NAME_SETS) {
                for (final List<Document> rows : PARITY_ROW_SETS) {
                    final String expected = renderDataset(() -> expectedExtractData(names, rows, rowType));
                    final String actual = renderDataset(() -> proxyExecutor(rows, new AtomicReference<>()).query(names, FILTER, rowType));

                    assertEquals(expected, actual, () -> rowType.getSimpleName() + " " + names + " " + rows);
                }
            }
        }
    }

    @Test
    public void testDocumentAndMapRowsBsonProjectionMatchExtractData() {
        for (final Class<?> rowType : List.of(Document.class, Map.class)) {
            for (final List<Document> rows : PARITY_ROW_SETS) {
                final AtomicReference<Bson> projection = new AtomicReference<>();
                final Bson include = new Document("a", 1);
                final String expected = renderDataset(() -> MongoDBBase.extractData(null, rows, rowType));
                final String actual = renderDataset(() -> proxyExecutor(rows, projection).query(include, FILTER, null, rowType));

                assertEquals(expected, actual, () -> rowType.getSimpleName() + " " + rows);
                assertEquals(include, projection.get());
            }
        }
    }

    @Test
    public void testMapSubclassRowsMatchRawMapRows() {
        final List<Document> rows = List.of(new Document("a", 1).append("b", "x"), new Document("b", "y"));

        assertEquals(renderDataset(() -> proxyExecutor(rows, new AtomicReference<>()).query(List.of("b", "a"), FILTER, Map.class)),
                renderDataset(() -> proxyExecutor(rows, new AtomicReference<>()).query(List.of("b", "a"), FILTER, LinkedHashMap.class)));
    }

    @Test
    public void testNullColumnRejectedBeforeCallingFind() {
        for (final Class<?> rowType : List.of(Document.class, Map.class, Binary.class)) {
            final QueryFixture fixture = new QueryFixture(List.of(new Document(), MongoIterableStubs.CURSOR_FAILURE));
            final List<String> names = Arrays.asList("address.city", null);
            final IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> fixture.executor.query(names, EMPTY_FILTER, rowType));
            final ExecutionException async = assertThrows(ExecutionException.class, () -> fixture.executor.async().query(names, EMPTY_FILTER, rowType).get());

            assertEquals("Null column name found in: " + names, error.getMessage());
            assertEquals(error.getMessage(), async.getCause().getMessage());
            verify(fixture.collection, never()).find(any(Bson.class));
        }
    }

    @Test
    public void testNullSelectedNameIsRejectedEvenForZeroCount() {
        for (final Class<?> rowType : List.of(Document.class, Map.class, LinkedHashMap.class)) {
            assertThrows(IllegalArgumentException.class,
                    () -> proxyExecutor(List.of(), new AtomicReference<>()).query(Arrays.asList("a", null), FILTER, null, 0, 0, rowType), rowType::getName);
        }
    }

    @Test
    public void testQuerySingleSelectedFieldSingleValueRowTypeBuildsTheSameColumn() throws Exception {
        final List<String> names = List.of("b");

        QueryFixture fixture = new QueryFixture(binaryRows());
        assertBinaryColumn(fixture.executor.query(names, EMPTY_FILTER, Binary.class));
        fixture.assertCursorsClosed();

        assertBinaryColumn(new QueryFixture(binaryRows()).executor.query(names, EMPTY_FILTER, 0, 10, Binary.class));
        assertBinaryColumn(new QueryFixture(binaryRows()).executor.query(names, EMPTY_FILTER, null, Binary.class));
        assertBinaryColumn(new QueryFixture(binaryRows()).executor.query(names, EMPTY_FILTER, null, 0, 10, Binary.class));
        assertBinaryColumn(new QueryFixture(binaryRows()).executor.query(new LinkedHashSet<>(names), EMPTY_FILTER, Binary.class));
        assertBinaryColumn(new QueryFixture(binaryRows()).executor.async().query(names, EMPTY_FILTER, Binary.class).get());
        assertBinaryColumn(new MongoCollectionMapper<>(new QueryFixture(binaryRows()).executor, Binary.class).query(names, EMPTY_FILTER));

        final Dataset dataset = new QueryFixture(binaryRows()).executor.query(names, EMPTY_FILTER, Binary.class);
        dataset.addColumn("c", new ArrayList<>(Arrays.asList(1, 2, 3, 4)));
        dataset.set(1, 0, BIN_4);
        assertEquals(List.of("b", "c"), dataset.columnNames());
        assertEquals(BIN_4, dataset.get(1, 0));

        fixture = new QueryFixture(List.of());
        final Dataset empty = fixture.executor.query(names, EMPTY_FILTER, Binary.class);
        assertEquals(List.of("b"), empty.columnNames());
        assertEquals(0, empty.size());
        fixture.assertCursorsClosed();

        final List<Document> nested = Arrays.asList(new Document("a", new Document("b", BIN_1)), new Document("a", null), new Document("_id", 3));
        final Dataset dotted = new QueryFixture(nested).executor.query(List.of("a.b"), EMPTY_FILTER, Binary.class);
        assertEquals(List.of("a.b"), dotted.columnNames());
        assertEquals(Arrays.asList(BIN_1, null, null), dotted.getColumn("a.b"));

        assertThrows(ClassCastException.class,
                () -> new QueryFixture(List.of(new Document("a", List.of(1)))).executor.query(List.of("a.b"), EMPTY_FILTER, Binary.class));
        assertEquals(4, new QueryFixture(binaryRows()).executor.query(names, EMPTY_FILTER, Document.class).size());
    }

    @Test
    public void testQuerySingleSelectedFieldKeepsFetchThenConvertFailureOrder() {
        final QueryFixture cursorFails = new QueryFixture(Arrays.asList(new Document("b", OID_1), new Document("b", BIN_1), MongoIterableStubs.CURSOR_FAILURE));
        final MongoException cursorFailure = assertThrows(MongoException.class, () -> cursorFails.executor.query(List.of("b"), EMPTY_FILTER, Binary.class));
        assertEquals("cursor failure at row 2", cursorFailure.getMessage());
        cursorFails.assertCursorsClosed();

        final QueryFixture twoFailures = new QueryFixture(
                Arrays.asList(new Document("b", BIN_1), new Document("b", OID_1), new Document("b", OID_2), new Document("b", BIN_4)));
        final IllegalArgumentException conversionFailure = assertThrows(IllegalArgumentException.class,
                () -> twoFailures.executor.query(List.of("b"), EMPTY_FILTER, Binary.class));
        assertTrue(conversionFailure.getMessage().contains(OID_1.toHexString()), conversionFailure.getMessage());
        twoFailures.assertCursorsClosed();
        assertEquals(4, twoFailures.cursors.get(0).rowsRead(), "the cursor is drained after a conversion failure");
    }

    @Test
    public void testQueryDuplicatedSelectedNamesSingleValueRowTypeRejectsTheDuplicate() {
        final List<String> names = List.of("b", "b");
        final List<Document> rows = List.of(new Document("_id", OID_1).append("b", BIN_1));

        final IllegalArgumentException matched = assertThrows(IllegalArgumentException.class,
                () -> new QueryFixture(rows).executor.query(names, EMPTY_FILTER, Binary.class));
        assertTrue(matched.getMessage().contains("Duplicated column names found in: [b, b]"), matched.getMessage());

        final List<Document> holderRows = List.of(new Document("_id", OID_1).append("b", "x"));
        final IllegalArgumentException holder = assertThrows(IllegalArgumentException.class,
                () -> new QueryFixture(holderRows).executor.query(names, EMPTY_FILTER, Holder.class));
        assertTrue(holder.getMessage().contains("Duplicated column names found in: [b, b]"), holder.getMessage());

        final IllegalArgumentException empty = assertThrows(IllegalArgumentException.class,
                () -> new QueryFixture(List.of()).executor.query(names, EMPTY_FILTER, Binary.class));
        assertTrue(empty.getMessage().contains("Duplicated column names"), empty.getMessage());

        final ExecutionException async = assertThrows(ExecutionException.class,
                () -> new QueryFixture(rows).executor.async().query(names, EMPTY_FILTER, Binary.class).get());
        assertTrue(async.getCause() instanceof IllegalArgumentException, String.valueOf(async.getCause()));
        assertTrue(async.getCause().getMessage().contains("Duplicated column names"), async.getCause().getMessage());
    }

    @Test
    public void testQueryDuplicatedSelectedNamesRejectedBeforeTheQueryRuns() {
        final List<Document> rows = List.of(new Document("_id", OID_1).append("b", BIN_1).append("a", new Document("b", 1)));

        for (final List<String> names : List.of(List.of("b", "b"), List.of("a.b", "a.b"), List.of("b", "a.b", "b"))) {
            final String expected = "Duplicated column names found in: " + names;

            for (final Class<?> rowType : List.of(Binary.class, Holder.class, Map.class, Document.class)) {
                final List<QueryFixture> fixtures = new ArrayList<>();
                final List<Callable<?>> calls = new ArrayList<>();
                final Supplier<MongoCollectionExecutor> next = () -> {
                    final QueryFixture fixture = new QueryFixture(rows);
                    fixtures.add(fixture);
                    return fixture.executor;
                };

                calls.add(() -> next.get().query(names, EMPTY_FILTER, rowType));
                calls.add(() -> next.get().query(names, EMPTY_FILTER, 0, 10, rowType));
                calls.add(() -> next.get().query(names, EMPTY_FILTER, null, rowType));
                calls.add(() -> next.get().query(names, EMPTY_FILTER, null, 0, 10, rowType));
                calls.add(() -> next.get().query(names, EMPTY_FILTER, null, 0, 0, rowType));

                for (final Callable<?> call : calls) {
                    final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, call::call);
                    assertEquals(expected, e.getMessage());
                }

                final ExecutionException async = assertThrows(ExecutionException.class, () -> next.get().async().query(names, EMPTY_FILTER, rowType).get());
                assertEquals(expected, async.getCause().getMessage());

                for (final QueryFixture fixture : fixtures) {
                    verify(fixture.collection, never()).find(any(Bson.class));
                    assertTrue(fixture.cursors.isEmpty(), "no cursor is opened");
                }
            }

            final QueryFixture mapperFixture = new QueryFixture(rows);
            final IllegalArgumentException mapperEx = assertThrows(IllegalArgumentException.class,
                    () -> new MongoCollectionMapper<>(mapperFixture.executor, Document.class).query(names, EMPTY_FILTER));
            assertEquals(expected, mapperEx.getMessage());
            verify(mapperFixture.collection, never()).find(any(Bson.class));
        }

        final QueryFixture distinct = new QueryFixture(rows);
        assertEquals(List.of("b", "a.b"), distinct.executor.query(List.of("b", "a.b"), EMPTY_FILTER, Map.class).columnNames());
        verify(distinct.collection).find(any(Bson.class));
        assertEquals(List.of("b"), new QueryFixture(rows).executor.query(new LinkedHashSet<>(List.of("b", "b")), EMPTY_FILTER, Binary.class).columnNames());
    }

    @Test
    public void testQueryBsonProjectionSingleValueRowTypeNamesTheColumnAfterTheField() throws Exception {
        for (final SingleValueCase c : singleValueCases()) {
            final List<Document> rows = List.of(new Document("v", c.stored()));

            assertSingleColumn(c, "v", new QueryFixture(rows).executor.query(SINGLE_PROJECTION, EMPTY_FILTER, null, c.rowType()));
            assertSingleColumn(c, "v", new QueryFixture(rows).executor.query(SINGLE_PROJECTION, EMPTY_FILTER, null, 0, 10, c.rowType()));
            assertSingleColumn(c, "v", new QueryFixture(rows).executor.async().query(SINGLE_PROJECTION, EMPTY_FILTER, null, c.rowType()).get());
            assertSingleColumn(c, "v", new QueryFixture(rows).executor.async().query(SINGLE_PROJECTION, EMPTY_FILTER, null, 0, 10, c.rowType()).get());
            assertSingleColumn(c, "v", new MongoCollectionMapper<>(new QueryFixture(rows).executor, c.rowType()).query(SINGLE_PROJECTION, EMPTY_FILTER, null));
        }
    }

    @Test
    public void testQueryOneSelectedFieldSingleValueRowTypeReadsThatField() throws Exception {
        for (final SingleValueCase c : singleValueCases()) {
            final List<Document> rows = List.of(new Document("_id", 1).append("v", c.stored()));
            final List<String> names = List.of("v");

            assertSingleColumn(c, "v", new QueryFixture(rows).executor.query(names, EMPTY_FILTER, c.rowType()));
            assertSingleColumn(c, "v", new QueryFixture(rows).executor.query(names, EMPTY_FILTER, 0, 10, c.rowType()));
            assertSingleColumn(c, "v", new QueryFixture(rows).executor.query(names, EMPTY_FILTER, null, c.rowType()));
            assertSingleColumn(c, "v", new QueryFixture(rows).executor.query(names, EMPTY_FILTER, null, 0, 10, c.rowType()));
            assertSingleColumn(c, "v", new QueryFixture(rows).executor.async().query(names, EMPTY_FILTER, c.rowType()).get());
            assertSingleColumn(c, "v", new MongoCollectionMapper<>(new QueryFixture(rows).executor, c.rowType()).query(names, EMPTY_FILTER));
        }
    }

    @Test
    public void testQueryFilterOnlySingleValueRowTypeRejectsTheIdColumn() {
        final String expected = "against the columns [_id, v]: a scalar row needs exactly one column";

        for (final SingleValueCase c : singleValueCases()) {
            final List<Document> rows = List.of(new Document("_id", 1).append("v", c.stored()));

            assertIae(expected, () -> new QueryFixture(rows).executor.query(EMPTY_FILTER, c.rowType()));
            assertIae(expected, () -> new QueryFixture(rows).executor.query(EMPTY_FILTER, 0, 10, c.rowType()));
            assertIae(expected, () -> new QueryFixture(rows).executor.query((Bson) null, EMPTY_FILTER, null, c.rowType()));
            assertIae(expected, () -> new QueryFixture(rows).executor.query(List.of(), EMPTY_FILTER, c.rowType()));
            assertIae(expected, () -> new QueryFixture(rows).executor.query((List<String>) null, EMPTY_FILTER, null, 0, 10, c.rowType()));
            assertAsyncIae(expected, () -> new QueryFixture(rows).executor.async().query(EMPTY_FILTER, c.rowType()).get());
            assertIae(expected, () -> new MongoCollectionMapper<>(new QueryFixture(rows).executor, c.rowType()).query(EMPTY_FILTER));
        }
    }

    @Test
    public void testQueryFilterOnlyIdOnlyDocumentReadsTheIdColumn() throws Exception {
        final Dataset holder = new QueryFixture(List.of(new Document("_id", 7))).executor.query(EMPTY_FILTER, Holder.class);
        assertEquals(List.of("_id"), holder.columnNames());
        assertEquals(7, ((Holder<?>) holder.get(0, 0)).value());

        final Dataset flag = new QueryFixture(List.of(new Document("_id", true))).executor.async().query(EMPTY_FILTER, MutableBoolean.class).get();
        assertEquals(List.of("_id"), flag.columnNames());
        assertTrue(((MutableBoolean) flag.get(0, 0)).value());
    }

    @Test
    public void testQueryTwoFieldsSingleValueRowTypeRejectsTheDocument() {
        final String multiple = "Cannot convert document with multiple non-_id fields to single-value type";

        for (final SingleValueCase c : singleValueCases()) {
            final List<Document> rows = List.of(new Document("_id", 1).append("v", c.stored()));

            assertIae(multiple, () -> new QueryFixture(rows).executor.query(List.of("v", "w"), EMPTY_FILTER, c.rowType()));
            assertIae(multiple, () -> new QueryFixture(rows).executor.query(List.of("v", "w"), EMPTY_FILTER, 0, 10, c.rowType()));
            assertIae(multiple, () -> new QueryFixture(rows).executor.query(List.of("v", "w"), EMPTY_FILTER, null, c.rowType()));
            assertIae(multiple, () -> new QueryFixture(rows).executor.query(List.of("v", "w"), EMPTY_FILTER, null, 0, 10, c.rowType()));
            assertAsyncIae(multiple, () -> new QueryFixture(rows).executor.async().query(List.of("v", "w"), EMPTY_FILTER, c.rowType()).get());
            assertIae(multiple, () -> new MongoCollectionMapper<>(new QueryFixture(rows).executor, c.rowType()).query(List.of("v", "w"), EMPTY_FILTER));
            assertIae("a scalar row needs exactly one column", () -> new QueryFixture(rows).executor.query(List.of("v", "_id"), EMPTY_FILTER, c.rowType()));

            final List<Document> twoFields = List.of(new Document("v", c.stored()).append("w", c.stored()));
            assertIae(multiple, () -> new QueryFixture(twoFields).executor.query(EXCLUDE_ID, EMPTY_FILTER, null, c.rowType()));
        }
    }

    @Test
    public void testQueryUnsupportedRowTypeRejectedBeforeTheQuery() {
        for (final Class<?> rowType : List.<Class<?>> of(MutableInt.class, Pair.class)) {
            final QueryFixture fixture = new QueryFixture(List.of(new Document("_id", 1).append("v", 5)));

            assertIae("The target class must be an entity class", () -> fixture.executor.query(EMPTY_FILTER, rowType));
            assertIae("The target class must be an entity class", () -> fixture.executor.query(SINGLE_PROJECTION, EMPTY_FILTER, null, rowType));
            assertIae("The target class must be an entity class", () -> fixture.executor.query(List.of("v"), EMPTY_FILTER, rowType));
            verify(fixture.collection, never()).find(any(Bson.class));
        }
    }

    // ---- Grouping path validation and null-group-key array regressions ----

    @Test
    public void testGroupByAndCountPathSyntaxIsCheckedBeforeTheCountColumn() {
        final QueryFixture fixture = new QueryFixture(List.of());

        for (final List<String> names : List.of(List.of("a..b", "count"), List.of("count..x"))) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> fixture.executor.groupByAndCount(names, Map.class));
            assertFalse(e.getMessage().contains("conflicts with the count column"), e.getMessage());
            assertThrows(IllegalArgumentException.class, () -> new MongoCollectionMapper<>(fixture.executor, Map.class).groupByAndCount(names));
        }

        assertIae("Group field name 'count' conflicts with the count column", () -> fixture.executor.groupByAndCount(List.of("count", "a..b"), Map.class));
        verify(fixture.collection, never()).aggregate(anyList());
        verify(fixture.collection, never()).aggregate(anyList(), eq(Document.class));
    }

    @Test
    public void testCountColumnRejectsNestedOutputPathCollision() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final MongoCollectionExecutor exec = aggregateProxyExecutor(pipeline, List.of());

        assertThrows(IllegalArgumentException.class, () -> exec.groupByAndCount("count.value", Map.class));
        assertThrows(IllegalArgumentException.class, () -> exec.groupByAndCount(List.of("status", "count.value"), Map.class));

        exec.groupByAndCount("count.value", Document.class).close();
        assertEquals(List.of(new Document("$group", new Document("_id", "$count.value").append("count", new Document("$sum", 1)))), pipeline.get());

        exec.groupByAndCount(List.of("count"), Document.class).close();
        assertEquals(List.of(new Document("$group", new Document("_id", new Document("count", ifNull("$count"))).append("count", new Document("$sum", 1)))),
                pipeline.get());

        exec.groupByAndCount("counter.value", Map.class).close();
        assertEquals("$_id", ((Document) pipeline.get().get(1)).get("$project", Document.class).get("counter.value"));
    }

    @Test
    public void testCountColumnNameHasSingleSource() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        aggregateProxyExecutor(pipeline, List.of()).groupByAndCount("status", Map.class).close();
        final String countField = MongoDBBase.GROUP_COUNT_FIELD;

        assertEquals(new Document("$sum", 1), ((Document) pipeline.get().get(0)).get("$group", Document.class).get(countField));
        assertEquals(1, ((Document) pipeline.get().get(1)).get("$project", Document.class).get(countField));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkGroupFieldNotCountColumn(MongoDBBase.GROUP_COUNT_FIELD, Map.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkGroupFieldNotCountColumn(MongoDBBase.GROUP_COUNT_FIELD + ".value", Object.class));
        MongoDBBase.checkGroupFieldNotCountColumn(MongoDBBase.GROUP_COUNT_FIELD + "er", Map.class);
        MongoDBBase.checkGroupFieldNotCountColumn(MongoDBBase.GROUP_COUNT_FIELD, Document.class);
    }

    @Test
    public void testEmbeddedIdProjectionRejectsEmptySegmentsWithoutModifyingProjection() {
        for (final String key : List.of("_id.", "_id..a", "_id.a.", "_id.a..b")) {
            final Document project = new Document("_id", 0).append("status", "$status").append(key, "$x");
            final Document original = new Document(project);

            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.rebuildEmbeddedIdProjection(project), key);
            assertEquals(original, project, key);
        }
    }

    @Test
    public void testEmbeddedIdProjectionRejectsOverlappingPathsWithoutModifyingProjection() {
        for (final List<String> keys : List.of(List.of("_id.a", "_id.a.b"), List.of("_id.a.b", "_id.a"), List.of("_id.a.b.c", "_id.a"),
                List.of("_id.a", "_id.a.b.c"))) {
            final Document project = new Document("_id", 0);
            keys.forEach(key -> project.append(key, "$" + key));
            final Document original = new Document(project);

            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.rebuildEmbeddedIdProjection(project), keys.toString());
            assertEquals(original, project, keys.toString());
        }
    }

    @Test
    public void testEmbeddedIdProjectionKeepsDocumentExpressionsAsLeaves() {
        final Document expression = new Document("$toUpper", "$x");
        final Document single = new Document("_id.a", expression);
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("a", expression)))),
                MongoDBBase.rebuildEmbeddedIdProjection(single));

        for (final boolean expressionFirst : new boolean[] { true, false }) {
            final Document project = expressionFirst ? new Document("_id.a", new Document("$toUpper", "$x")).append("_id.a.b", "$y")
                    : new Document("_id.a.b", "$y").append("_id.a", new Document("$toUpper", "$x"));
            final Document original = new Document(project);

            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.rebuildEmbeddedIdProjection(project), String.valueOf(expressionFirst));
            assertEquals(original, project);
            assertEquals(new Document("$toUpper", "$x"), project.get("_id.a"));
        }
    }

    @Test
    public void testEmbeddedIdProjectionNestsSiblingsAndLeavesOtherKeys() {
        final Document project = new Document("_id", 0).append("_id.n.a", "$p").append("status", "$s").append("_id.n.b", "$q").append("_id.c", "$r");

        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("n", new Document("a", "$p").append("b", "$q")).append("c", "$r"))))
                .append("status", "$s"), MongoDBBase.rebuildEmbeddedIdProjection(project));

        final Document withoutIdPaths = new Document("_id", 0).append("status", "$s");
        assertSame(withoutIdPaths, MongoDBBase.rebuildEmbeddedIdProjection(withoutIdPaths));
        assertEquals(new Document("_id", 0).append("status", "$s"), withoutIdPaths);
    }

    @Test
    public void testEmbeddedIdProjectionRebuildsNestedAndSiblingFields() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final MongoCollectionExecutor exec = aggregateProxyExecutor(pipeline, List.of());

        exec.groupByAndCount(List.of("_id.nested.part", "_id.nested.other", "status"), Map.class).close();

        final Document id = new Document("nested", new Document("part", "$_id._id.nested.part").append("other", "$_id._id.nested.other"));
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(id))).append("status", "$_id.status").append("count", 1),
                ((Document) pipeline.get().get(1)).get("$project"));
    }

    @SuppressWarnings("rawtypes")
    @Test
    public void testSingleFieldGroupAndDistinctRejectMalformedPaths() {
        final MongoCollectionExecutor exec = aggregateProxyExecutor(new AtomicReference<>(), List.of());
        final MongoCollectionMapper<Map> mapper = new MongoCollectionMapper<>(exec, Map.class);

        for (final String name : List.of("address..city", ".city", "address.", "_id.")) {
            assertThrows(IllegalArgumentException.class, () -> exec.groupBy(name), name);
            assertThrows(IllegalArgumentException.class, () -> exec.groupBy(name, Map.class), name);
            assertThrows(IllegalArgumentException.class, () -> exec.groupBy(name, String.class), name);
            assertThrows(IllegalArgumentException.class, () -> exec.groupByAndCount(name), name);
            assertThrows(IllegalArgumentException.class, () -> exec.groupByAndCount(name, Map.class), name);
            assertThrows(IllegalArgumentException.class, () -> mapper.distinct(name), name);
            assertThrows(IllegalArgumentException.class, () -> mapper.distinct(name, new Document("active", true)), name);
            assertThrows(IllegalArgumentException.class, () -> mapper.groupBy(name), name);
            assertThrows(IllegalArgumentException.class, () -> mapper.groupByAndCount(name), name);
        }
    }

    @Test
    public void testCompositeGroupRejectsMalformedOrOverlappingPaths() {
        final MongoCollectionExecutor exec = aggregateProxyExecutor(new AtomicReference<>(), List.of());

        for (final List<String> names : List.of(List.of("address", "address.city"), List.of("address.city", "address"), List.of("address..city"),
                List.of(".city"), List.of("address."), List.of(""), Arrays.asList("address", null))) {
            assertThrows(IllegalArgumentException.class, () -> exec.groupBy(names), names.toString());
            assertThrows(IllegalArgumentException.class, () -> exec.groupByAndCount(names, Map.class), names.toString());
        }
    }

    @Test
    public void testCompositeGroupBuildsNestedKeyDocuments() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final MongoCollectionExecutor exec = aggregateProxyExecutor(pipeline, List.of());

        exec.groupBy(List.of("address.city", "address.zip", "status", "address.city", "status")).close();

        final Document key = new Document("address", new Document("city", ifNull("$address.city")).append("zip", ifNull("$address.zip"))).append("status",
                ifNull("$status"));
        assertEquals(List.of(new Document("$group", new Document("_id", key))), pipeline.get());

        exec.groupByAndCount(List.of("address.city", "address.zip", "status"), Map.class).close();

        assertEquals(List.of(new Document("$group", new Document("_id", key).append("count", new Document("$sum", 1))),
                new Document("$project",
                        new Document("_id", 0).append("address.city", "$_id.address.city")
                                .append("address.zip", "$_id.address.zip")
                                .append("status", "$_id.status")
                                .append("count", 1))),
                pipeline.get());
    }

    @Test
    public void testEmbeddedIdPathCompositeGroupingAvoidsParentExclusion() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final MongoCollectionExecutor exec = aggregateProxyExecutor(pipeline, List.of());

        exec.groupBy(List.of("_id.part", "status"), Map.class).close();
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id._id.part")))).append("status", "$_id.status"),
                ((Document) pipeline.get().get(1)).get("$project"));
    }

    @Test
    public void testEmbeddedIdPathGroupingRetainsProjectedValue() {
        final AtomicReference<List<? extends Bson>> pipeline = new AtomicReference<>();
        final Document row = new Document("_id", new Document("part", "x"));
        final MongoCollectionExecutor exec = aggregateProxyExecutor(pipeline, List.of(row));

        assertEquals(List.of(row), exec.groupBy("_id.part", Map.class).toList());
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id")))),
                ((Document) pipeline.get().get(1)).get("$project"));

        exec.groupByAndCount("_id.part", Map.class).close();
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id")))).append("count", 1),
                ((Document) pipeline.get().get(1)).get("$project"));
    }

    @Test
    public void testSharedGroupingHelpersRejectNullDocuments() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.appendGroupField(null, "status"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.rebuildEmbeddedIdProjection(null));
    }

    @Test
    public void testSharedGroupingHelpersValidateAndBuildPaths() {
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkGroupFieldPath(null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkGroupFieldPath(""));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkGroupFieldPath("a..b"));
        MongoDBBase.checkGroupFieldPath("a.b");

        final Document groupFields = new Document();
        MongoDBBase.appendGroupField(groupFields, "address.city");
        assertEquals(new Document("address", new Document("city", ifNull("$address.city"))), groupFields);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.appendGroupField(groupFields, "address"));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.checkGroupFieldNotCountColumn("count.value", Map.class));
        MongoDBBase.checkGroupFieldNotCountColumn("count.value", Document.class);

        final Document project = new Document("_id", 0).append("_id.part", "$_id");
        assertEquals(new Document("_id", new Document("$mergeObjects", List.of(new Document("part", "$_id")))),
                MongoDBBase.rebuildEmbeddedIdProjection(project));
    }

    @Test
    public void testGroupBySingleFieldKeepsArrayKeysHoldingNull() {
        final List<List<? extends Bson>> pipelines = stubGroupOutputs(keyRows());

        assertAllPresent(executor.groupBy("tags", java.util.Optional.class).toList());
        assertEquals(List.of(new Document("$group", new Document("_id", "$tags")), NullGroupKeyStages.nonNullKeyMatch("_id")), pipelines.get(0));
    }

    @Test
    public void testGroupByCollectionPlainFieldKeepsArrayKeysHoldingNull() {
        final List<List<? extends Bson>> pipelines = stubGroupOutputs(keyRows("tags"));

        assertAllPresent(executor.groupBy(List.of("tags"), java.util.Optional.class).toList());
        assertAllPresent(executor.groupBy(Arrays.asList("tags", "tags"), java.util.Optional.class).toList());

        for (final List<? extends Bson> pipeline : pipelines) {
            assertEquals(3, pipeline.size());
            assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.tags"), pipeline.get(1));
        }
    }

    @Test
    public void testGroupByCollectionDottedFieldKeepsArrayKeysHoldingNull() {
        final List<List<? extends Bson>> pipelines = stubGroupOutputs(keyRows("a", "tags"));

        assertAllPresent(executor.groupBy(List.of("a.tags"), java.util.Optional.class).toList());

        assertEquals(3, pipelines.get(0).size());
        assertEquals(NullGroupKeyStages.nonNullKeyMatch("_id.a.tags"), pipelines.get(0).get(1));
        assertEquals(new Document("$project", new Document("_id", "$_id.a.tags")), pipelines.get(0).get(2));
    }

    @Test
    public void testNullAndMissingScalarGroupKeysFollowDocumentedRule() {
        final List<List<? extends Bson>> pipelines = stubGroupOutputs(Arrays.asList(new Document("_id", null), new Document("_id", 5)));

        assertEquals(List.of(5), executor.groupBy("n", int.class).toList());
        assertEquals(List.of(OptionalInt.of(5)), executor.groupBy("n", OptionalInt.class).toList());
        assertEquals(Arrays.asList(null, 5), executor.groupBy("n", Integer.class).toList());
        assertEquals(List.of(new Document("$group", new Document("_id", "$n"))), pipelines.get(2));
    }

    // ---- Helpers and fixtures ----

    private record SingleValueCase(Class<?> rowType, Object stored, Consumer<Object> cellCheck) {
    }

    private static List<SingleValueCase> singleValueCases() {
        final Binary binary = new Binary(new byte[] { 1, 2 });

        return List.of(new SingleValueCase(Holder.class, "x", cell -> assertEquals("x", ((Holder<?>) cell).value())),
                new SingleValueCase(MutableBoolean.class, true, cell -> assertTrue(((MutableBoolean) cell).value())),
                new SingleValueCase(Triple.class, List.of(1, 2, 3), cell -> assertEquals(Triple.of(1, 2, 3), cell)),
                new SingleValueCase(Binary.class, binary, cell -> assertEquals(binary, cell)),
                new SingleValueCase(BsonString.class, "s", cell -> assertEquals(new BsonString("s"), cell)),
                new SingleValueCase(GregorianCalendar.class, new Date(86_400_000L), cell -> {
                    final GregorianCalendar calendar = (GregorianCalendar) cell;
                    assertEquals(86_400_000L, calendar.getTimeInMillis());
                    assertEquals("UTC", calendar.getTimeZone().getID());
                }),
                new SingleValueCase(ByteBuffer.class, new Binary(new byte[] { 1, 2, 3 }), cell -> assertEquals(ByteBuffer.wrap(new byte[] { 1, 2, 3 }), cell)),
                new SingleValueCase(TimeZone.class, "Asia/Tokyo", cell -> assertEquals("Asia/Tokyo", ((TimeZone) cell).getID())));
    }

    private static void assertSingleColumn(final SingleValueCase c, final String column, final Dataset dataset) {
        assertEquals(List.of(column), dataset.columnNames(), c.rowType().getName());
        assertEquals(1, dataset.size(), c.rowType().getName());
        assertInstanceOf(c.rowType(), dataset.get(0, 0), c.rowType().getName());
        c.cellCheck().accept(dataset.get(0, 0));
    }

    private static void assertIae(final String expectedPart, final Executable call) {
        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, call);
        assertTrue(e.getMessage().contains(expectedPart), e.getMessage());
    }

    private static void assertAsyncIae(final String expectedPart, final Executable call) {
        final ExecutionException e = assertThrows(ExecutionException.class, call);
        assertInstanceOf(IllegalArgumentException.class, e.getCause(), String.valueOf(e.getCause()));
        assertTrue(e.getCause().getMessage().contains(expectedPart), e.getCause().getMessage());
    }

    private static List<Document> binaryRows() {
        return Arrays.asList(new Document("_id", 1).append("b", BIN_1), new Document("_id", 2), new Document("_id", 3).append("b", null),
                new Document("_id", 4).append("b", BIN_4));
    }

    private static void assertBinaryColumn(final Dataset dataset) {
        assertEquals(List.of("b"), dataset.columnNames());
        assertEquals(Arrays.asList(BIN_1, null, null, BIN_4), dataset.getColumn("b"));
    }

    private static String renderDataset(final Callable<Dataset> read) {
        try {
            final Dataset dataset = read.call();
            final List<List<Object>> rows = new ArrayList<>();

            for (int i = 0; i < dataset.size(); i++) {
                final List<Object> row = new ArrayList<>();

                for (int j = 0; j < dataset.columnCount(); j++) {
                    row.add(dataset.get(i, j));
                }

                rows.add(row);
            }

            return dataset.columnNames() + " " + rows;
        } catch (final Exception e) {
            return e.getClass().getName();
        }
    }

    private static Dataset expectedExtractData(final List<String> names, final List<Document> rows, final Class<?> rowType) {
        return names != null && MongoCollectionSupport.hasDottedName(names) ? MongoCollectionSupport.extractDottedColumns(names, rows, rowType)
                : MongoDBBase.extractData(names, rows, rowType);
    }

    @SuppressWarnings("unchecked")
    private static MongoCollectionExecutor proxyExecutor(final List<Document> rows, final AtomicReference<Bson> projection) {
        final FindIterable<Document> iterable = (FindIterable<Document>) Proxy.newProxyInstance(FindIterable.class.getClassLoader(),
                new Class<?>[] { FindIterable.class }, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "iterator", "cursor": {
                            final Iterator<Document> it = rows.iterator();
                            return Proxy.newProxyInstance(MongoCursor.class.getClassLoader(), new Class<?>[] { MongoCursor.class },
                                    (cursor, cursorMethod, cursorArgs) -> switch (cursorMethod.getName()) {
                                        case "hasNext" -> it.hasNext();
                                        case "next" -> it.next();
                                        case "close" -> null;
                                        default -> throw new UnsupportedOperationException(cursorMethod.getName());
                                    });
                        }
                        case "projection":
                            projection.set((Bson) args[0]);
                            return proxy;
                        case "sort", "skip", "limit":
                            return proxy;
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });

        final MongoCollection<Document> coll = (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(),
                new Class<?>[] { MongoCollection.class }, (proxy, method, args) -> switch (method.getName()) {
                    case "find" -> iterable;
                    case "getNamespace" -> null;
                    default -> throw new UnsupportedOperationException(method.getName());
                });

        return new MongoCollectionExecutor(coll, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
    }

    @SuppressWarnings("unchecked")
    private static MongoCollectionExecutor aggregateProxyExecutor(final AtomicReference<List<? extends Bson>> pipeline, final List<Document> rows) {
        final AggregateIterable<Document> iterable = (AggregateIterable<Document>) Proxy.newProxyInstance(AggregateIterable.class.getClassLoader(),
                new Class<?>[] { AggregateIterable.class }, (proxy, method, args) -> {
                    if (method.getName().equals("iterator")) {
                        final Iterator<Document> iterator = rows.iterator();
                        return Proxy.newProxyInstance(MongoCursor.class.getClassLoader(), new Class<?>[] { MongoCursor.class },
                                (cursor, cursorMethod, cursorArgs) -> switch (cursorMethod.getName()) {
                                    case "hasNext" -> iterator.hasNext();
                                    case "next" -> iterator.next();
                                    case "close" -> null;
                                    default -> throw new UnsupportedOperationException(cursorMethod.getName());
                                });
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        final MongoCollection<Document> collection = (MongoCollection<Document>) Proxy.newProxyInstance(MongoCollection.class.getClassLoader(),
                new Class<?>[] { MongoCollection.class }, (proxy, method, args) -> {
                    if (method.getName().equals("aggregate")) {
                        pipeline.set((List<? extends Bson>) args[0]);
                        return iterable;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
        return new MongoCollectionExecutor(collection, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
    }

    @SuppressWarnings("unchecked")
    private List<List<? extends Bson>> stubGroupOutputs(final List<Document> groupOutputs) {
        final List<List<? extends Bson>> pipelines = new ArrayList<>();
        when(mockCollection.aggregate(anyList(), eq(Document.class))).thenAnswer(invocation -> {
            final List<? extends Bson> pipeline = invocation.getArgument(0);
            pipelines.add(pipeline);

            final AggregateIterable<Document> iterable = mock(AggregateIterable.class);
            MongoIterableStubs.stubRows(iterable, NullGroupKeyStages.runAfterGroup(pipeline, groupOutputs));
            return iterable;
        });
        return pipelines;
    }

    private static List<Document> keyRows(final String... path) {
        final List<Document> rows = new ArrayList<>();

        for (final Object key : Arrays.asList(Arrays.asList(1, null), Arrays.asList((Object) null), null, List.of(2))) {
            Object value = key;

            for (int i = path.length - 1; i >= 0; i--) {
                value = new Document(path[i], value);
            }

            rows.add(new Document("_id", value));
        }

        return rows;
    }

    private static void assertAllPresent(final List<?> results) {
        assertEquals(3, results.size(), results.toString());

        for (final Object result : results) {
            assertTrue(((java.util.Optional<?>) result).isPresent(), results.toString());
        }
    }

    private static Document ifNull(final String fieldPath) {
        return new Document("$ifNull", Arrays.asList(fieldPath, null));
    }

    private static final class QueryFixture {
        final MongoCollectionExecutor executor;
        final List<MongoIterableStubs.ListCursor<?>> cursors;
        final MongoCollection<Document> collection;

        @SuppressWarnings("unchecked")
        QueryFixture(final List<?> rows) {
            collection = mock(MongoCollection.class);
            final FindIterable<Document> find = mock(FindIterable.class);
            when(collection.find(any(Bson.class))).thenReturn(find);
            when(find.projection(any())).thenReturn(find);
            when(find.sort(any())).thenReturn(find);
            when(find.skip(anyInt())).thenReturn(find);
            when(find.limit(anyInt())).thenReturn(find);
            when(find.first()).thenReturn(rows.isEmpty() ? null : (Document) rows.get(0));
            cursors = MongoIterableStubs.stubRows(find, rows);
            executor = new MongoCollectionExecutor(collection, MongoDBBase.DEFAULT_ASYNC_EXECUTOR);
        }

        void assertCursorsClosed() {
            assertTrue(!cursors.isEmpty(), "a cursor was opened");

            for (final MongoIterableStubs.ListCursor<?> cursor : cursors) {
                assertTrue(cursor.isClosed(), "every opened cursor is closed");
            }
        }
    }

    public static class LongMap extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }
}
