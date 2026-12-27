/*
 * Copyright (c) 2026, Haiyang Li. All rights reserved.
 */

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
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.GregorianCalendar;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonNull;
import org.bson.BsonString;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.landawn.abacus.annotation.Column;
import com.landawn.abacus.annotation.Entity;
import com.landawn.abacus.annotation.Id;
import com.landawn.abacus.util.AsyncExecutor;
import com.landawn.abacus.util.Beans;
import com.landawn.abacus.util.Dataset;
import com.landawn.abacus.util.Holder;
import com.landawn.abacus.util.MutableBoolean;
import com.landawn.abacus.util.Triple;
import com.mongodb.BasicDBObject;
import com.mongodb.MongoException;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoIterable;

/**
 * Tests for {@link MongoDBBase#extractData} overloads and dataset projection/extraction boundaries.
 */
class MongoDBBaseExtractDataTest {

    // ---- Basic extractData overloads & empty / null schemas ----

    @Test
    @SuppressWarnings("unchecked")
    void extractDataBasicOverloadsReturnDatasets() {
        final List<Document> docs = Arrays.asList(new Document("id", 1).append("name", "test1"), new Document("id", 2).append("name", "test2"));
        final FindIterable<Document> findIterable = mock(FindIterable.class);
        MongoIterableStubs.stubRows(findIterable, docs);

        assertNotNull(MongoDBBase.extractData(docs));
        assertNotNull(MongoDBBase.extractData(findIterable));
        assertNotNull(MongoDBBase.extractData(findIterable, NameBean.class));
        assertNotNull(MongoDBBase.extractData(Arrays.asList("id", "name"), findIterable, Map.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(findIterable, null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(findIterable, String.class));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(docs, (Class<?>) null));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(null, docs, (Class<?>) null));
    }

    @Test
    void extractDataNullAndEmptyListsYieldEmptyDataset() {
        assertEquals(0, MongoDBBase.extractData((List<?>) null).size());
        assertEquals(0, MongoDBBase.extractData((List<?>) null, ValueBean.class).size());
        assertEquals(0, MongoDBBase.extractData(Arrays.asList("value"), (List<?>) null, ValueBean.class).size());
        assertEquals(0, MongoDBBase.extractData(Collections.emptyList()).size());
    }

    @Test
    void extractDataFromBeanAndBasicDBObjectLists() {
        final ValueBean e1 = new ValueBean();
        e1.setValue("x");
        final ValueBean e2 = new ValueBean();
        e2.setValue("y");
        final List<ValueBean> beans = Arrays.asList(e1, e2);

        final Dataset all = MongoDBBase.extractData(beans);
        assertEquals(2, all.size());
        assertTrue(all.containsColumn("value"));

        assertEquals(1, MongoDBBase.extractData(Arrays.asList("value"), List.of(e1), ValueBean.class).size());

        final List<BasicDBObject> dbRows = Arrays.asList(new BasicDBObject("value", "a").append("extra", "x"),
                new BasicDBObject("value", "b").append("extra", "y"));
        final Dataset converted = MongoDBBase.extractData(dbRows, ValueBean.class);
        assertEquals(Arrays.asList("value"), converted.columnNames());
        assertEquals(Arrays.asList("a", "b"), converted.getColumn("value"));

        final Dataset selected = MongoDBBase.extractData(Arrays.asList("value"), dbRows, ValueBean.class);
        assertEquals(Arrays.asList("value"), selected.columnNames());
        assertEquals("a", selected.toList(ValueBean.class).get(0).getValue());
        assertEquals("b", selected.toList(ValueBean.class).get(1).getValue());

        final ValueBean beanA = new ValueBean();
        beanA.setValue("a");
        final List<ValueBean> mixed = MongoDBBase.extractData(Arrays.asList(beanA, new BasicDBObject("value", "b"), null), ValueBean.class)
                .toList(ValueBean.class);
        assertEquals(3, mixed.size());
        assertEquals("a", mixed.get(0).getValue());
        assertEquals("b", mixed.get(1).getValue());
        assertNull(mixed.get(2).getValue());

        final OtherValueBean other = new OtherValueBean();
        other.setValue("c");
        assertEquals("c", MongoDBBase.extractData(Arrays.asList(other), ValueBean.class).toList(ValueBean.class).get(0).getValue());

        assertEquals(2, MongoDBBase.extractData(Arrays.asList(new Document("value", "a"), new Document("value", "b")), ValueBean.class).size());
        assertEquals(2,
                MongoDBBase.extractData(Arrays.asList("a"), Arrays.asList(new Document("a", 1).append("b", 2), new Document("a", 3).append("b", 4)), Map.class)
                        .size());
    }

    @Test
    void extractDataBeanTargetMapsObjectIdAndConvertsPropertyTypesBeforeDatasetCreation() {
        final ObjectId oid = new ObjectId(MongoDBBaseTestFixtures.SAMPLE_OID_HEX);
        final BasicDBObject idRow = new BasicDBObject("_id", oid).append("name", "alice");
        final Dataset fromIdRow = MongoDBBase.extractData(Arrays.asList(idRow), Row.class);
        assertEquals(Arrays.asList("id", "name"), fromIdRow.columnNames());
        assertEquals(Collections.singletonList(oid.toHexString()), fromIdRow.getColumn("id"));
        assertEquals(Collections.singletonList("alice"), fromIdRow.getColumn("name"));

        final ObjectIdRow bean = new ObjectIdRow();
        bean.setId(oid);
        bean.setName("alice");
        final Row typedBean = new Row();
        typedBean.setId(oid.toHexString());
        typedBean.setName("alice");
        final BasicDBObject map = new BasicDBObject("_id", oid).append("name", "alice");
        final Document document = new Document("_id", oid).append("name", "alice");

        for (final List<?> rows : Arrays.<List<?>> asList(Collections.singletonList(bean), Arrays.asList(map, bean), Arrays.asList(bean, map),
                Arrays.asList(document, bean), Arrays.asList(typedBean, bean))) {
            for (final List<String> selectedProperties : Arrays.<List<String>> asList(null, Collections.emptyList(), Arrays.asList("id", "name"))) {
                final Dataset result = MongoDBBase.extractData(selectedProperties, rows, Row.class);
                final String context = "First row: " + rows.get(0).getClass().getSimpleName() + ", selected properties: " + selectedProperties;

                assertEquals(Arrays.asList("id", "name"), result.columnNames(), context);
                assertEquals(Collections.nCopies(rows.size(), oid.toHexString()), result.getColumn("id"), context);
                assertEquals(Collections.nCopies(rows.size(), "alice"), result.getColumn("name"), context);
            }
        }

        assertSame(oid, bean.getId());
        assertSame(oid, map.get("_id"));
        assertSame(oid, document.get("_id"));
    }

    @Test
    void extractDataDocumentFirstAndBeanTargetPassPositionalAndBeanRowsThrough() {
        final List<ValueBean> fromArray = MongoDBBase.extractData(Arrays.asList(new Document("value", "a"), new Object[] { "b" }), ValueBean.class)
                .toList(ValueBean.class);
        assertEquals(List.of("a", "b"), fromArray.stream().map(ValueBean::getValue).toList());

        final List<ValueBean> fromList = MongoDBBase.extractData(Arrays.asList(new Document("value", "a"), Arrays.asList("b")), ValueBean.class)
                .toList(ValueBean.class);
        assertEquals(List.of("a", "b"), fromList.stream().map(ValueBean::getValue).toList());

        final OtherValueBean other = new OtherValueBean();
        other.setValue("c");
        final List<ValueBean> fromBean = MongoDBBase.extractData(Arrays.asList(new Document("value", "a"), other), ValueBean.class).toList(ValueBean.class);
        assertEquals(List.of("a", "c"), fromBean.stream().map(ValueBean::getValue).toList());

        final List<String> columns = Arrays.asList("id", "name");
        assertAll(() -> {
            final Dataset ds = MongoDBBase.extractData(columns, Arrays.asList(new Object[] { "1", "a" }, new Object[] { "2", "b" }), Row.class);
            assertEquals(columns, ds.columnNames());
            assertEquals(Arrays.asList("a", "b"), ds.getColumn("name"));
        }, () -> {
            final Dataset ds = MongoDBBase.extractData(columns, Collections.singletonList(Arrays.asList("1", "a")), Row.class);
            assertEquals(Collections.singletonList("a"), ds.getColumn("name"));
        }, () -> {
            final Dataset ds = MongoDBBase.extractData(columns, Arrays.asList(new BasicDBObject("name", "x"), new Object[] { "2", "b" }), Row.class);
            assertEquals(Arrays.asList("x", "b"), ds.getColumn("name"));
        }, () -> {
            final ObjectIdRow otherRow = new ObjectIdRow();
            otherRow.setName("o");
            final Dataset ds = MongoDBBase.extractData(columns, Arrays.asList(new BasicDBObject("name", "x"), otherRow), Row.class);
            assertEquals(Arrays.asList("x", "o"), ds.getColumn("name"));
        });
    }

    @Test
    void extractDataReadsEntityAnnotatedMapRowTypeLikeMapClass() {
        final ValueBean bean = new ValueBean();
        bean.setValue("a");
        final List<Object> rows = Arrays.asList(bean, new Document("value", "b"));
        final List<Object> expected = Arrays.asList(Arrays.asList("value"),
                Arrays.asList(Collections.singletonMap("value", "a"), Collections.singletonMap("value", "b")));

        assertAll(() -> assertEquals(expected, datasetShape(MongoDBBase.extractData(rows, HashMap.class))),
                () -> assertEquals(expected, datasetShape(MongoDBBase.extractData(rows, PlainEntityMap.class))),
                () -> assertEquals(expected, datasetShape(MongoDBBase.extractData(rows, OwnedEntityMap.class))),
                () -> assertEquals(expected, datasetShape(MongoDBBase.extractData(Arrays.asList("value"), rows, PlainEntityMap.class))),
                () -> assertEquals(expected, datasetShape(MongoDBBase.extractData(iterable(rows), OwnedEntityMap.class))));
    }

    @Test
    void directColumnExtractionKeepsNestedValuesAndMissingCellsInPlace() {
        final Document nested = new Document("x", 7);
        final List<Document> rows = Arrays.asList(new Document("v", nested), null, new Document(), new Document("v", List.of(1, 2)));
        final List<Object> expected = Arrays.asList(nested, null, null, List.of(1, 2));
        assertEquals(expected, MongoDBBase.extractData(List.of("v"), rows, Object.class).getColumn("v"));
        assertEquals(expected, MongoDBBase.extractData(rows, Object.class).getColumn("v"));
    }

    @Test
    void nullFirstRowIsARowOfNullsWithoutSelectPropNames() {
        final Dataset beans = MongoDBBase.extractData(rows(null, new Document("name", "x")), NameBean.class);
        final Dataset maps = MongoDBBase.extractData(rows(null, new BasicDBObject("a", 1)), Integer.class);

        assertAll(() -> assertEquals(2, beans.size()), () -> assertEquals(List.of("name"), beans.columnNames()),
                () -> assertNull(beans.toList(NameBean.class).get(0).getName()), () -> assertEquals("x", beans.toList(NameBean.class).get(1).getName()),
                () -> assertEquals(List.of("a"), maps.columnNames()), () -> assertNull(cell(maps, 0)), () -> assertEquals(1, cell(maps, 1)));
    }

    @SuppressWarnings("unchecked")
    @Test
    void extractDataWithoutRowsKeepsTheSelectedColumns() {
        final List<String> names = Arrays.asList("name", "address.city");
        final List<String> flatNames = Arrays.asList("value");
        final List<Object> noRows = new ArrayList<>();
        final MongoIterable<Document> none = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(none, Collections.emptyList());

        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class);
        when(collection.find(any(Bson.class))).thenReturn(found);
        when(found.projection(any())).thenReturn(found);
        when(found.sort(any())).thenReturn(found);
        when(found.skip(anyInt())).thenReturn(found);
        when(found.limit(anyInt())).thenReturn(found);
        MongoIterableStubs.stubRows(found, Collections.emptyList());
        final MongoCollectionExecutor sync = new MongoDB(mock(com.mongodb.client.MongoDatabase.class)).collectionExecutor(collection);

        final com.mongodb.reactivestreams.client.MongoCollection<Document> reactiveCollection = mock(com.mongodb.reactivestreams.client.MongoCollection.class);
        final com.mongodb.reactivestreams.client.FindPublisher<Document> publisher = mock(com.mongodb.reactivestreams.client.FindPublisher.class);
        when(reactiveCollection.find(any(Bson.class))).thenReturn(publisher);
        when(publisher.projection(any())).thenReturn(publisher);
        when(publisher.sort(any())).thenReturn(publisher);
        when(publisher.skip(anyInt())).thenReturn(publisher);
        when(publisher.limit(anyInt())).thenReturn(publisher);
        doAnswer(invocation -> {
            reactor.core.publisher.Flux.<Document> empty().subscribe((org.reactivestreams.Subscriber<? super Document>) invocation.getArgument(0));
            return null;
        }).when(publisher).subscribe(any());
        final com.landawn.abacus.da.mongodb.reactivestreams.MongoCollectionExecutor reactive = new com.landawn.abacus.da.mongodb.reactivestreams.MongoDB(
                mock(com.mongodb.reactivestreams.client.MongoDatabase.class)).collectionExecutor(reactiveCollection);

        final java.util.stream.Stream<Executable> perRowType = java.util.stream.Stream
                .of(Map.class, HashMap.class, Document.class, ValueBean.class, OwnedEntityMap.class)
                .map(rowType -> () -> {
                    final Dataset ds = MongoDBBase.extractData(names, noRows, rowType);
                    assertEquals(names, ds.columnNames(), rowType.getSimpleName());
                    assertEquals(0, ds.size(), rowType.getSimpleName());
                });

        final java.util.stream.Stream<Executable> paths = java.util.stream.Stream.of(
                () -> assertEquals(names, MongoDBBase.extractData(names, (List<?>) null, Map.class).columnNames()),
                () -> assertEquals(names, MongoDBBase.extractData(names, none, ValueBean.class).columnNames()),
                () -> assertTrue(MongoDBBase.extractData(names, noRows, Map.class).getColumn("name").isEmpty()),
                () -> assertEquals(Arrays.asList("b", "a"),
                        MongoDBBase.extractData(new LinkedHashSet<>(Arrays.asList("b", "a")), noRows, Map.class).columnNames()),
                () -> assertEquals(names, sync.query(names, new Document(), Map.class).columnNames()),
                () -> assertEquals(flatNames, sync.query(flatNames, new Document(), ValueBean.class).columnNames()),
                () -> assertEquals(names, reactive.query(names, new Document(), Map.class).block().columnNames()),
                () -> assertEquals(flatNames, reactive.query(flatNames, new Document(), ValueBean.class).block().columnNames()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(Arrays.asList("a", "a"), noRows, Map.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(Arrays.asList("a", "a"), Arrays.asList(new Document("a", 1)), Map.class)),
                () -> assertEquals(2, MongoDBBase.extractData(names, Arrays.asList(null, null), Map.class).size()),
                () -> assertTrue(MongoDBBase.extractData(null, noRows, Map.class).columnNames().isEmpty()),
                () -> assertTrue(MongoDBBase.extractData(Collections.emptyList(), noRows, Map.class).columnNames().isEmpty()),
                () -> assertTrue(MongoDBBase.extractData(none, Map.class).columnNames().isEmpty()));

        assertAll(java.util.stream.Stream.concat(perRowType, paths));
    }

    // ---- Duplicated & dotted selectPropNames ----

    @Test
    void duplicatedSelectPropNamesReportedAsDuplicates() {
        final List<Object> rows = new ArrayList<>(List.of(new Document("a", 1).append("b", 2)));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("a", "a"), rows, Object[].class));

        assertTrue(e.getMessage().contains("Duplicated column names"), e.getMessage());
    }

    @Test
    void duplicatedSelectPropNamesRejectedUpFrontForEveryRowType() {
        final List<Object> rows = List.of(new Document("_id", new ObjectId("65530f000000000000000001")).append("a", 1));

        for (final Class<?> rowType : new Class<?>[] { Binary.class, Holder.class, Object.class, String.class, Object[].class, Map.class, DecimalBean.class }) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("a", "a"), rows, rowType));
            final IllegalArgumentException empty = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(List.of("a", "a"), List.of(), rowType));
            final IllegalArgumentException iterable = !(Beans.isBeanClass(rowType) || Map.class.isAssignableFrom(rowType)) ? e
                    : assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("a", "a"), iterable(rows), rowType));

            assertAll(rowType.getName(), () -> assertEquals("Duplicated column names found in: [a, a]", e.getMessage()),
                    () -> assertTrue(empty.getMessage().contains("Duplicated column names found in: [a, a]"), empty.getMessage()),
                    () -> assertEquals("Duplicated column names found in: [a, a]", iterable.getMessage()));
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void mongoIterableInvalidSelectPropNamesRejectedBeforeCursorIsOpened() {
        final MongoIterable<Object> findIterable = mock(MongoIterable.class);
        final List<MongoIterableStubs.ListCursor<?>> opened = MongoIterableStubs.stubRows(findIterable, List.of(new Document("a", 1)));

        for (final Class<?> rowType : new Class<?>[] { Map.class, Binary.class, DecimalBean.class }) {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(List.of("a", "a"), findIterable, rowType));

            assertEquals("Duplicated column names found in: [a, a]", e.getMessage(), rowType.getName());
            final List<String> nullName = Collections.singletonList(null);
            final IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(nullName, findIterable, rowType));
            assertEquals("Null column name found in: [null]", missing.getMessage(), rowType.getName());
            assertEquals(missing.getMessage(),
                    assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(nullName, List.of(new Document("a", 1)), rowType)).getMessage());
        }

        assertEquals(0, opened.size(), "cursors opened");
        assertEquals(List.of("a"), MongoDBBase.extractData(List.of("a"), findIterable, Map.class).columnNames());
    }

    @Test
    void dottedSelectPropNamesResolveThroughEmbeddedDocuments() {
        final Document row = new Document("address", new Document("city", "x").append("geo", new Document("lat", 1))).append("n", 5)
                .append("items", List.of(new Document("q", 1)))
                .append("a.b", "literal")
                .append("a", new Document("b", "nested"));
        final List<String> names = List.of("address.city", "address.geo.lat", "address.zip", "n.x", "items.q", "a.b", "missing.x");

        assertAll(
                () -> assertArrayEquals(new Object[] { "x", 1, null, null, null, "literal", null },
                        firstRow(MongoDBBase.extractData(names, List.of(row), Object[].class))),
                () -> assertEquals(List.of(Arrays.asList("x", 1, null, null, null, "literal", null)),
                        MongoDBBase.extractData(names, List.of(row), List.class).toList(List.class)),
                () -> assertEquals("x", firstRow(MongoDBBase.extractData(List.of("address.city"), List.of(row), String.class))[0]),
                () -> assertEquals(new Document("lat", 1), firstRow(MongoDBBase.extractData(List.of("address.geo"), List.of(row), Object.class))[0]),
                () -> assertNull(firstRow(MongoDBBase.extractData(List.of("address.city"), List.of(row), Map.class))[0]));
    }

    @Test
    void datasetProjectionUsesStringEqualityForIdentityMapColumnsAndPaths() {
        final Map<String, Object> row = new IdentityHashMap<>();
        final Map<String, Object> nested = new IdentityHashMap<>();
        nested.put(new String("b"), 4);
        row.put(new String("value"), 2);
        row.put(new String("a"), nested);
        final List<?> rows = List.of(new Document("value", 1).append("a", new Document("b", 3)), row);

        assertEquals(List.of(1, 2), MongoDBBase.extractData(rows, Map.class).getColumn("value"));
        assertEquals(List.of(1, 2), MongoDBBase.extractData(List.of("value"), rows, Map.class).getColumn("value"));
        assertEquals(List.of(1, 2), MongoDBBase.extractData(List.of("value"), rows, Object.class).getColumn("value"));
        assertEquals(List.of(3, 4), MongoDBBase.extractData(List.of("a.b"), rows, Object.class).getColumn("a.b"));
    }

    // ---- Map, positional, Set, PriorityQueue & mixed rows ----

    @Test
    void extractDataMapTargetPassesPositionalAndScalarRowsThroughWithSelectPropNames() {
        final List<String> columns = Arrays.asList("id", "name");

        assertAll(() -> {
            final Dataset ds = MongoDBBase.extractData(columns, Arrays.asList(new Document("name", "x"), new Object[] { "2", "b" }), Map.class);
            assertEquals(columns, ds.columnNames());
            assertEquals(Arrays.asList(null, "2"), ds.getColumn("id"));
            assertEquals(Arrays.asList("x", "b"), ds.getColumn("name"));
        }, () -> {
            final Dataset ds = MongoDBBase.extractData(columns, Arrays.asList(new Document("name", "x"), Arrays.asList("2", "b")), Document.class);
            assertEquals(Arrays.asList(null, "2"), ds.getColumn("id"));
            assertEquals(Arrays.asList("x", "b"), ds.getColumn("name"));
        }, () -> {
            final Map<String, Object> first = new LinkedHashMap<>();
            first.put("name", "x");
            final Dataset ds = MongoDBBase.extractData(columns, Arrays.asList(first, null, new Object[] { "2", "b" }), LinkedHashMap.class);
            assertEquals(Arrays.asList("x", null, "b"), ds.getColumn("name"));
        }, () -> {
            final Dataset ds = MongoDBBase.extractData(Collections.singletonList("name"), Arrays.asList(new Document("name", "x"), "y"), Map.class);
            assertEquals(Arrays.asList("x", "y"), ds.getColumn("name"));
        }, () -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(columns, Arrays.asList(new Document("name", "x"), "y"), Map.class));
            assertFalse(e.getMessage().contains("Not a bean class"), e.getMessage());
        }, () -> {
            final Row bean = new Row();
            bean.setId("1");
            bean.setName("o");
            final Dataset ds = MongoDBBase.extractData(columns, Arrays.asList(new Document("name", "x"), bean, new Object[] { "2", "b" }), Map.class);
            assertEquals(Arrays.asList(null, "1", "2"), ds.getColumn("id"));
            assertEquals(Arrays.asList("x", "o", "b"), ds.getColumn("name"));
        });
    }

    @Test
    void extractDataMapTargetInferringColumnNamesRejectsNonMapNonBeanRowsClearly() {
        final Document doc = new Document("name", "x");

        assertAll(() -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(null, Arrays.asList(doc, new Object[] { "2", "b" }), Map.class));
            assertTrue(e.getMessage().contains("java.lang.Object[]") && !e.getMessage().contains("Not a bean class"), e.getMessage());
        }, () -> {
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(Collections.emptyList(), Arrays.asList(doc, new ArrayList<>(Arrays.asList("2", "b"))), Document.class));
            assertTrue(e.getMessage().contains("java.util.ArrayList") && !e.getMessage().contains("Not a bean class"), e.getMessage());
        }, () -> {
            final Map<String, Object> first = new LinkedHashMap<>();
            first.put("name", "x");
            final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(Arrays.asList(first, "y"), LinkedHashMap.class));
            assertTrue(e.getMessage().contains("java.lang.String") && !e.getMessage().contains("Not a bean class"), e.getMessage());
        }, () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(Arrays.asList(doc, null), Map.class)), () -> {
            final Row bean = new Row();
            bean.setId("1");
            bean.setName("o");
            final Dataset ds = MongoDBBase.extractData(Arrays.asList(doc, bean), Map.class);
            assertEquals(Arrays.asList("name", "id"), ds.columnNames());
            assertEquals(Arrays.asList("x", "o"), ds.getColumn("name"));
            assertEquals(Arrays.asList(null, "1"), ds.getColumn("id"));
        });
    }

    @Test
    void extractDataConvertsMixedRowsIndividually() {
        final Row bean = new Row();
        bean.setId("bean-id");
        bean.setName("bean");
        final Document document = new Document("id", "document-id").append("name", "document");
        final Map<String, Object> map = Map.of("id", "map-id", "name", "map");

        assertEquals(List.of("document", "map", "bean"), MongoDBBase.extractData(Arrays.asList(document, map, bean), Row.class).getColumn("name"));
        assertEquals(List.of("map", "bean"), MongoDBBase.extractData(Arrays.asList(map, bean), Map.class).getColumn("name"));
        assertEquals(List.of("document", "bean"), MongoDBBase.extractData(Arrays.asList(document, bean), Map.class).getColumn("name"));
    }

    @Test
    void beanRowsOfAMapTargetAreReadByIdentifierColumnAndAliasNames() {
        final CountRow bean = new CountRow();
        bean.setKey("1");
        bean.setCount(2);
        final Document document = new Document("_id", 3L).append("row_count", 4L).append("KEY", 5L);
        final List<String> columns = List.of("_id", "row_count", "KEY", "count", "unknown");

        for (final Class<?> target : List.of(Map.class, Document.class, LongValues.class)) {
            for (final List<?> rows : List.of(List.of(bean, document), List.of(document, bean))) {
                final Dataset data = MongoDBBase.extractData(columns, rows, target);
                final int beanRow = rows.indexOf(bean);

                assertEquals(columns, data.columnNames());
                assertEquals("[1, 2, 1, 2, null]", data.getRow(beanRow).toString(), target.getName());
                assertEquals("[3, 4, 5, null, null]", data.getRow(1 - beanRow).toString(), target.getName());
            }

            assertEquals("[1, 2, 1, 2, null]", MongoDBBase.extractData(columns, List.of(bean), target).getRow(0).toString(), target.getName());
        }

        assertEquals(List.of(1L), MongoDBBase.extractData(List.of("_id"), List.of(bean), LongValues.class).getColumn("_id"));
    }

    @Test
    void boundMapSubclassExtractDataIsIndependentOfRowOrder() {
        final NumericRowBean beanRow = new NumericRowBean("10");
        final Document docRow = new Document("count", "20");

        final Dataset beanFirst = MongoDBBase.extractData(List.of(beanRow, docRow), LongValues.class);
        assertEquals(List.of("count"), beanFirst.columnNames());
        assertEquals(10L, (Long) beanFirst.get(0, 0));
        assertEquals(20L, (Long) beanFirst.get(1, 0));

        final Dataset docFirst = MongoDBBase.extractData(List.of(docRow, beanRow), LongValues.class);
        assertEquals(List.of("count"), docFirst.columnNames());
        assertEquals(20L, (Long) docFirst.get(0, 0));
        assertEquals(10L, (Long) docFirst.get(1, 0));
    }

    @Test
    void nullBeanPropertiesKeepTheirColumnsWhateverTheOtherRowsAre() {
        final NumericRowBean empty = new NumericRowBean();
        final Document other = new Document("name", "Bob");

        for (final List<Object> rows : List.of(List.<Object> of(empty, other), List.<Object> of(other, empty))) {
            final Dataset dataset = MongoDBBase.extractData(rows, Map.class);
            assertAll(() -> assertEquals(Set.of("count", "name"), Set.copyOf(dataset.columnNames())), () -> assertEquals(2, dataset.size()),
                    () -> assertEquals(Arrays.asList(null, null), dataset.getColumn("count")));
        }

        final Dataset bound = MongoDBBase.extractData(List.of(empty), LongValues.class);
        assertAll(() -> assertEquals(List.of("count"), bound.columnNames()), () -> assertEquals(Collections.singletonList(null), bound.getColumn("count")));
    }

    @Test
    void entityMapSubclassRowsGiveTheirKeysAsColumns() {
        final EntityMap first = new EntityMap();
        first.put("a", 1);
        first.put("b", "x");
        final EntityMap second = new EntityMap();
        second.put("a", 2);
        second.put("b", "y");

        for (final Dataset dataset : List.of(MongoDBBase.extractData(null, rows(first, second), Object.class), MongoDBBase.extractData(rows(first, second)),
                MongoDBBase.extractData(rows(first, second), EntityMap.class))) {
            assertAll(() -> assertEquals(List.of("a", "b"), dataset.columnNames()), () -> assertEquals(2, dataset.size()),
                    () -> assertEquals(List.of(1, 2), dataset.getColumn("a")), () -> assertEquals(List.of("x", "y"), dataset.getColumn("b")));
        }
    }

    @Test
    void entityCollectionRowsRemainPositionalDatasetRows() {
        final EntityLongs row = new EntityLongs(List.of(1L, 2L));
        final Dataset result = MongoDBBase.extractData(List.of("first", "second"), List.of(row), EntityLongs.class);

        assertEquals(List.of(1L), result.getColumn("first"));
        assertEquals(List.of(2L), result.getColumn("second"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("first"), List.of(row), EntityLongs.class));
    }

    @Test
    void documentRowsPositionalTargetsFollowSelectPropNames() {
        final List<Object> rows = new ArrayList<>(List.of(new Document("a", "A").append("b", "B")));

        for (final Class<?> rowType : new Class<?>[] { Object[].class, List.class }) {
            assertAll(() -> assertArrayEquals(new Object[] { "B", "A" }, firstRow(MongoDBBase.extractData(List.of("b", "a"), rows, rowType))),
                    () -> assertArrayEquals(new Object[] { "B" }, firstRow(MongoDBBase.extractData(List.of("b"), rows, rowType))),
                    () -> assertArrayEquals(new Object[] { "A", null }, firstRow(MongoDBBase.extractData(List.of("a", "c"), rows, rowType))));
        }

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(rows, Object[].class));
    }

    @Test
    void nonDocumentMapRowsPositionalAndObjectTargetsReadColumnsByName() {
        final TreeMap<String, Object> tree = new TreeMap<>(Map.of("a", "A", "b", "B"));
        final List<Object> treeRows = new ArrayList<>(List.of(tree));
        final List<Object> basicRows = new ArrayList<>(List.of(new BasicDBObject("a", "A").append("b", "B")));

        for (final Class<?> rowType : new Class<?>[] { Object[].class, List.class, Collection.class, Object.class, Integer.class, String.class,
                Serializable.class, HashSet.class }) {
            for (final List<Object> rows : List.of(treeRows, basicRows)) {
                final Dataset all = MongoDBBase.extractData(rows, rowType);

                assertAll(() -> assertArrayEquals(new Object[] { "B", "A" }, firstRow(MongoDBBase.extractData(List.of("b", "a"), rows, rowType))),
                        () -> assertArrayEquals(new Object[] { "B" }, firstRow(MongoDBBase.extractData(List.of("b"), rows, rowType))),
                        () -> assertEquals(List.of("a", "b"), all.columnNames()), () -> assertArrayEquals(new Object[] { "A", "B" }, firstRow(all)));
            }
        }

        final List<Object> zip = new ArrayList<>(List.of(new BasicDBObject("zip", 9)));

        assertArrayEquals(new Object[] { null }, firstRow(MongoDBBase.extractData(List.of("age"), zip, Integer.class)));
    }

    @Test
    void documentRowsScalarTargetsReadTheSelectedField() {
        final List<Object> rows = new ArrayList<>(List.of(new Document("a", 1).append("b", "x")));
        final List<Object> zip = new ArrayList<>(List.of(new Document("zip", 9)));

        assertAll(() -> assertEquals("x", firstRow(MongoDBBase.extractData(List.of("b"), rows, String.class))[0]),
                () -> assertEquals(1, firstRow(MongoDBBase.extractData(List.of("a"), rows, Integer.class))[0]),
                () -> assertEquals("x", firstRow(MongoDBBase.extractData(List.of("b"), rows, Object.class))[0]),
                () -> assertNull(firstRow(MongoDBBase.extractData(List.of("age"), zip, Integer.class))[0]),
                () -> assertEquals(9, firstRow(MongoDBBase.extractData(List.of("zip"), zip, Integer.class))[0]),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(rows, String.class)));
    }

    @Test
    void documentRowsSetTargetsRejectedForSeveralColumns() {
        final List<Object> rows = new ArrayList<>(List.of(new Document("a", "A").append("b", "B")));

        final IllegalArgumentException hashSet = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(List.of("b", "a"), rows, HashSet.class));

        assertAll(() -> assertTrue(hashSet.getMessage().contains("java.util.HashSet")), () -> assertTrue(hashSet.getMessage().contains("List or Object[]")),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("b", "a"), rows, TreeSet.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("b", "a"), rows, Set.class)),
                () -> assertArrayEquals(new Object[] { "B" }, firstRow(MongoDBBase.extractData(List.of("b"), rows, HashSet.class))));
    }

    @Test
    void linkedHashSetRowTypeRejectedForSeveralColumns() {
        final List<Object> rows = List.of(new Document("a", 1).append("b", 1));

        final IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(List.of("a", "b"), rows, LinkedHashSet.class));

        assertAll(() -> assertTrue(e.getMessage().contains("java.util.LinkedHashSet") && e.getMessage().contains("collapses equal values"), e.getMessage()),
                () -> assertArrayEquals(new Object[] { 1 }, firstRow(MongoDBBase.extractData(List.of("a"), rows, LinkedHashSet.class))),
                () -> assertArrayEquals(new Object[] { 1, 1 }, firstRow(MongoDBBase.extractData(List.of("a", "b"), rows, List.class))));
    }

    @Test
    void priorityQueueCannotPreserveSelectedColumnOrder() {
        final List<Document> rows = List.of(new Document("x", 2).append("y", 1));
        for (final Class<?> type : List.of(PriorityQueue.class, PriorityBlockingQueue.class)) {
            assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("x", "y"), rows, type));
            assertEquals(List.of(2), MongoDBBase.extractData(List.of("x"), rows, type).getColumn("x"));
        }
    }

    @Test
    void aPrimitiveArrayRowIsTheCellOfItsOneSelectedColumn() {
        final List<Document> rows = List.of(new Document("_id", 9).append("v", List.of(1, 2)), new Document("_id", 8).append("v", null),
                new Document("_id", 7).append("v", 3));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("_id", "v"), rows.subList(0, 1), int[].class));

        final List<Object> cells = MongoDBBase.extractData(List.of("v"), rows, int[].class).getColumn("v");
        assertArrayEquals(new int[] { 1, 2 }, (int[]) cells.get(0));
        assertNull(cells.get(1));
        assertArrayEquals(new int[] { 3 }, (int[]) cells.get(2));

        final List<Document> binaries = List.of(new Document("_id", 9).append("v", new Binary(new byte[] { 4, 5 })));
        assertArrayEquals(new byte[] { 4, 5 }, (byte[]) MongoDBBase.extractData(List.of("v"), binaries, byte[].class).getColumn("v").get(0));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("_id", "v"), binaries, byte[].class));

        assertEquals("[9, 5]",
                MongoDBBase.extractData(List.of("_id", "v"), List.of(new Document("v", 5).append("_id", 9)), Integer[].class).getRow(0).toString());
    }

    // ---- Single-value, scalar & BSON-value row types in extractData ----

    @Test
    void aNullScalarCannotMaskAnAdditionalProjectedColumn() {
        final Document row = new Document("_id", 7).append("value", null);
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of("_id", "value"), List.of(row), Integer.class));
        assertEquals(Arrays.asList((Integer) null), MongoDBBase.extractData(List.of("value"), List.of(row), Integer.class).getColumn("value"));
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(row), Integer.class));
    }

    @Test
    void scalarRowsNeedOneSelectedColumnWhateverTheirValuesAre() {
        final List<Document> rows = List.of(new Document("_id", "d1").append("name", null));

        for (final List<String> columns : List.of(List.of("name", "_id"), List.of("_id", "name"), List.of("_id", "unknown"))) {
            for (final Class<?> target : List.of(String.class, Integer.class, int.class, Comparable.class)) {
                final IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(columns, rows, target));
                assertTrue(e.getMessage().contains(columns.toString()), e.getMessage());
            }
        }

        assertEquals(Arrays.asList((Object) null), MongoDBBase.extractData(List.of("name"), rows, String.class).getColumn("name"));
        assertEquals(1, MongoDBBase.extractData(List.of("name", "_id"), Arrays.asList((Object) null), String.class).size());
    }

    @Test
    void singleCellRowTypesHoldEmbeddedDocumentsAndArraysWhole() {
        final Document address = new Document("city", "x");
        final List<Object> rows = List.of(new Document("_id", 1).append("addr", address)
                .append("tags", List.of("t1", "t2"))
                .append("one", List.of("t1"))
                .append("arr", new Object[] { 1, 2 })
                .append("n", 5));

        for (final Class<?> rowType : new Class<?>[] { Object.class, Serializable.class }) {
            assertAll(rowType.getName(), () -> assertEquals(address, firstRow(MongoDBBase.extractData(List.of("addr"), rows, rowType))[0]),
                    () -> assertEquals(List.of("t1", "t2"), firstRow(MongoDBBase.extractData(List.of("tags"), rows, rowType))[0]),
                    () -> assertEquals(List.of("t1"), firstRow(MongoDBBase.extractData(List.of("one"), rows, rowType))[0]),
                    () -> assertArrayEquals(new Object[] { 1, 2 }, (Object[]) firstRow(MongoDBBase.extractData(List.of("arr"), rows, rowType))[0]),
                    () -> assertEquals(5, firstRow(MongoDBBase.extractData(List.of("n"), rows, rowType))[0]));
        }

        final Dataset inferred = MongoDBBase.extractData(List.of(new Document("addr", address)), Object.class);

        assertAll(() -> assertEquals(List.of("addr"), inferred.columnNames()), () -> assertEquals(address, firstRow(inferred)[0]));
    }

    @Test
    void singleCellRowTypesWithoutSelectPropNamesIndependentOfValueOrder() {
        final Document nested = new Document("a", new Document("x", 1));
        final Document scalar = new Document("a", 1);

        for (final Class<?> rowType : new Class<?>[] { Object.class, Serializable.class }) {
            final Dataset scalarFirst = MongoDBBase.extractData(List.of(scalar, nested), rowType);
            final Dataset nestedFirst = MongoDBBase.extractData(List.of(nested, scalar), rowType);

            assertAll(rowType.getName(), () -> assertEquals(List.of("a"), scalarFirst.columnNames()),
                    () -> assertEquals(List.of(1, new Document("x", 1)), scalarFirst.toList(Object[].class).stream().map(r -> r[0]).toList()),
                    () -> assertEquals(List.of(new Document("x", 1), 1), nestedFirst.toList(Object[].class).stream().map(r -> r[0]).toList()));
        }

        assertAll(() -> assertEquals(List.of("a"), MongoDBBase.extractData(List.of(new Document("a", List.of(1))), Iterable.class).columnNames()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(scalar), String.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(scalar), Integer.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(scalar), Comparable.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("_id", 1).append("a", 1)), Object.class)));
    }

    @Test
    void withoutSelectPropNamesLaterRowsAreReadByTheFirstRowsField() {
        final Binary bin1 = new Binary(new byte[] { 1 });
        final Binary bin2 = new Binary(new byte[] { 2 });

        final Dataset emptyRow = MongoDBBase.extractData(List.of(new Document("a", 1), new Document()), Object.class);
        final Dataset binaries = MongoDBBase.extractData(List.of(new Document("a", bin1), new Document(), new Document("a", bin2)), Binary.class);

        assertAll(() -> assertEquals(List.of("a"), emptyRow.columnNames()),
                () -> assertEquals(Arrays.asList(1, null), emptyRow.toList(Object[].class).stream().map(r -> r[0]).toList()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("a", 1), new Document("b", 2)), Object.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("a", 1), new Document("_id", 5)), Object.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("a", bin1), new Document("b", bin2)), Binary.class)),
                () -> assertEquals(List.of("a"), binaries.columnNames()),
                () -> assertEquals(Arrays.asList(bin1, null, bin2), binaries.toList(Object[].class).stream().map(r -> r[0]).toList()),
                () -> assertEquals(List.of(1, 2), firstRow(MongoDBBase.extractData(List.of(new Document("a", List.of(1, 2))), Iterable.class))[0]),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("a", new Object[] { 1, 2 })), Iterable.class)),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(List.of(new Document("a", new Document("x", 1))), Iterable.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(new Document("a", 1)), Iterable.class)));
    }

    @Test
    void nullFirstCellSingleCellRowTypes() {
        final Document nullA = new Document("a", null);
        final Document oneA = new Document("a", 1);
        final Document listA = new Document("a", new ArrayList<>(List.of(1, 2)));

        for (final Class<?> rowType : List.of(Object.class, Serializable.class)) {
            final Dataset nullFirst = MongoDBBase.extractData(List.of(nullA, oneA), rowType);
            final Dataset nullLast = MongoDBBase.extractData(List.of(oneA, nullA), rowType);
            final Dataset single = MongoDBBase.extractData(List.of(nullA), rowType);

            assertAll(rowType.getSimpleName(), () -> assertEquals(List.of("a"), nullFirst.columnNames()),
                    () -> assertEquals(List.of(row((Object) null), row(1)), rowsOf(nullFirst)),
                    () -> assertEquals(List.of(row(1), row((Object) null)), rowsOf(nullLast)), () -> assertEquals(List.of("a"), single.columnNames()),
                    () -> assertEquals(List.of(row((Object) null)), rowsOf(single)));
        }

        final Dataset iterable = MongoDBBase.extractData(List.of(nullA, listA), Iterable.class);

        assertAll(() -> assertEquals(List.of("a"), iterable.columnNames()),
                () -> assertEquals(List.of(row((Object) null), row(List.of(1, 2))), rowsOf(iterable)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void nullFirstCellBsonValueRowTypes() {
        final Binary binary = new Binary(new byte[] { 1 });

        final Dataset documents = MongoDBBase.extractData(List.of(new Document("a", null), new Document("a", binary)), Binary.class);
        final Dataset basicDbObjects = MongoDBBase.extractData(List.of(new BasicDBObject("a", null), new BasicDBObject("a", binary)), Binary.class);
        final Dataset single = MongoDBBase.extractData(List.of(new Document("a", null)), Binary.class);
        final Dataset bsonString = MongoDBBase.extractData(List.of(new Document("a", null), new Document("a", "x")), BsonString.class);

        final MongoIterable<Document> iterable = mock(MongoIterable.class);
        MongoIterableStubs.stubRows(iterable, List.of(new Document("a", null), new Document("a", binary)));
        final Dataset fromIterable = MongoDBBase.extractData(iterable, Binary.class);

        assertAll(() -> assertEquals(List.of(row((Object) null), row(binary)), rowsOf(documents)),
                () -> assertEquals(List.of("a"), basicDbObjects.columnNames()),
                () -> assertEquals(List.of(row((Object) null), row(binary)), rowsOf(basicDbObjects)),
                () -> assertEquals(List.of(row((Object) null)), rowsOf(single)), () -> assertEquals(List.of("a"), bsonString.columnNames()),
                () -> assertNull(bsonString.get(0, 0)), () -> assertEquals(new BsonString("x"), bsonString.get(1, 0)),
                () -> assertEquals(List.of(row((Object) null), row(binary)), rowsOf(fromIterable)));
    }

    @Test
    void nullFirstCellBoundaries() {
        final Document withId = new Document("_id", new ObjectId()).append("a", null);

        assertAll(() -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(withId), Object.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(new Document("a", null)), String.class)),
                () -> assertEquals(List.of(row((Object) null), row(1)),
                        rowsOf(MongoDBBase.extractData(List.of("a"), List.of(new Document("a", null), new Document("a", 1)), Object.class))),
                () -> assertEquals(List.of(row(1), row((Object) null)),
                        rowsOf(MongoDBBase.extractData(List.of("a"), Arrays.asList(new Document("a", 1), null), Object.class))));
    }

    @Test
    void nonDocumentMapRowsReadLikeDocumentRowsForSingleValueBeans() {
        final List<Object> basic = new ArrayList<>(List.of(new BasicDBObject("d", new Date(0))));
        final List<Object> documents = new ArrayList<>(List.of(new Document("d", new Date(0))));
        final List<Object> basicWithId = new ArrayList<>(List.of(new BasicDBObject("_id", 1).append("d", new Date(0))));
        final List<Object> documentsWithId = new ArrayList<>(List.of(new Document("_id", 1).append("d", new Date(0))));

        final Dataset basicCalendars = MongoDBBase.extractData(basic, GregorianCalendar.class);
        final Dataset documentCalendars = MongoDBBase.extractData(documents, GregorianCalendar.class);
        final IllegalArgumentException basicError = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(basicWithId, GregorianCalendar.class));
        final IllegalArgumentException documentError = assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(documentsWithId, GregorianCalendar.class));
        final Dataset buffers = MongoDBBase.extractData(new ArrayList<>(List.of(new BasicDBObject("b", ByteBuffer.wrap(new byte[] { 7 })))), ByteBuffer.class);
        final Dataset strings = MongoDBBase.extractData(new ArrayList<>(List.of(new BasicDBObject("s", 5))), String.class);

        assertAll(() -> assertEquals(List.of("d"), basicCalendars.columnNames()), () -> assertEquals(List.of("d"), documentCalendars.columnNames()),
                () -> assertInstanceOf(GregorianCalendar.class, firstRow(basicCalendars)[0]),
                () -> assertEquals(0L, ((GregorianCalendar) firstRow(basicCalendars)[0]).getTimeInMillis()),
                () -> assertEquals(0L, ((GregorianCalendar) firstRow(documentCalendars)[0]).getTimeInMillis()),
                () -> assertEquals(documentError.getMessage(), basicError.getMessage()),
                () -> assertTrue(documentError.getMessage().contains("a scalar row needs exactly one column"), documentError.getMessage()),
                () -> assertEquals(List.of("b"), buffers.columnNames()), () -> assertEquals(ByteBuffer.wrap(new byte[] { 7 }), firstRow(buffers)[0]),
                () -> assertEquals(List.of("s"), strings.columnNames()), () -> assertEquals(5, firstRow(strings)[0]));
    }

    @Test
    void nonDocumentMapRowsMapBeanAndBinaryTargetsStillWork() {
        final NameBean bean = new NameBean();
        bean.setName("b");

        assertAll(() -> assertEquals(1, firstRow(MongoDBBase.extractData(new ArrayList<>(List.of(new BasicDBObject("a", 1))), Map.class))[0]),
                () -> assertEquals("x",
                        MongoDBBase.extractData(new ArrayList<>(List.of(new BasicDBObject("name", "x"))), NameBean.class)
                                .toList(NameBean.class)
                                .get(0)
                                .getName()),
                () -> assertEquals("x",
                        MongoDBBase.extractData(new ArrayList<>(List.of(bean, new BasicDBObject("name", "x"))), NameBean.class)
                                .toList(NameBean.class)
                                .get(1)
                                .getName()),
                () -> assertInstanceOf(Binary.class,
                        firstRow(MongoDBBase.extractData(new ArrayList<>(List.of(new BasicDBObject("s", new byte[] { 1 }))), Binary.class))[0]));
    }

    @Test
    void singleValueBeanClassFillsColumnOfDocumentsOneField() {
        for (final boolean documents : new boolean[] { true, false }) {
            final Function<Object, Object> row = value -> documents ? new Document("v", value) : new BasicDBObject("v", value);

            final Dataset holders = MongoDBBase.extractData(rows(row.apply("x"), row.apply(null), row.apply("y")), Holder.class);
            final Dataset flags = MongoDBBase.extractData(null, rows(row.apply(true), row.apply(null), row.apply(false)), MutableBoolean.class);
            final Dataset triples = MongoDBBase.extractData(rows(row.apply("[1, 2, 3]")), Triple.class);
            final Dataset calendars = MongoDBBase.extractData(rows(row.apply(new Date(0))), GregorianCalendar.class);
            final Dataset buffers = MongoDBBase.extractData(rows(row.apply(new Binary(new byte[] { 1, 2 }))), ByteBuffer.class);

            assertAll(String.valueOf(documents), () -> assertEquals(List.of("v"), holders.columnNames()), () -> assertEquals(3, holders.size()),
                    () -> assertEquals("x", ((Holder<?>) cell(holders, 0)).value()), () -> assertNull(cell(holders, 1)),
                    () -> assertEquals("y", ((Holder<?>) cell(holders, 2)).value()), () -> assertEquals(List.of("v"), flags.columnNames()),
                    () -> assertTrue(((MutableBoolean) cell(flags, 0)).value()), () -> assertNull(cell(flags, 1)),
                    () -> assertEquals(MutableBoolean.of(false), cell(flags, 2)), () -> assertEquals(List.of("v"), triples.columnNames()),
                    () -> assertEquals(Triple.of(1, 2, 3).toString(), cell(triples, 0).toString()), () -> assertInstanceOf(Triple.class, cell(triples, 0)),
                    () -> assertEquals(List.of("v"), calendars.columnNames()),
                    () -> assertEquals(0L, ((GregorianCalendar) cell(calendars, 0)).getTimeInMillis()), () -> assertEquals(List.of("v"), buffers.columnNames()),
                    () -> assertEquals(ByteBuffer.wrap(new byte[] { 1, 2 }), cell(buffers, 0)));
        }
    }

    @Test
    void singleValueBeanClassFromMongoIterable() {
        final Dataset holders = MongoDBBase.extractData(iterable(rows(new Document("v", "x"), new Document("v", "y"))), Holder.class);
        final Dataset flags = MongoDBBase.extractData(null, iterable(rows(new Document("v", null), new Document("v", true))), MutableBoolean.class);
        final Dataset selected = MongoDBBase.extractData(List.of("v"), iterable(rows(new Document("_id", 1).append("v", "x").append("w", "y"))), Holder.class);

        assertAll(() -> assertEquals(List.of("v"), holders.columnNames()), () -> assertEquals("x", ((Holder<?>) cell(holders, 0)).value()),
                () -> assertEquals("y", ((Holder<?>) cell(holders, 1)).value()), () -> assertEquals(List.of("v"), flags.columnNames()),
                () -> assertNull(cell(flags, 0)), () -> assertEquals(MutableBoolean.of(true), cell(flags, 1)),
                () -> assertEquals(List.of("v"), selected.columnNames()), () -> assertEquals("x", ((Holder<?>) cell(selected, 0)).value()),
                () -> assertThrows(IllegalArgumentException.class,
                        () -> MongoDBBase.extractData(iterable(rows(new Document("v", "x"), new Document("w", "y"))), Holder.class)));
    }

    @Test
    void singleValueRowTypeNeedsExactlyOneColumn() {
        for (final Class<?> rowType : List.of(Holder.class, MutableBoolean.class, Triple.class, GregorianCalendar.class, Binary.class, BsonString.class)) {
            final Object value = rowType == MutableBoolean.class ? Boolean.TRUE
                    : rowType == Triple.class ? "[1, 2, 3]"
                            : rowType == GregorianCalendar.class ? new Date(0) : rowType == Binary.class ? new Binary(new byte[] { 1 }) : "x";
            final IllegalArgumentException document = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(rows(new Document("_id", 1).append("v", value)), rowType), rowType.getName());
            final IllegalArgumentException map = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(rows(new BasicDBObject("_id", 1).append("v", value)), rowType), rowType.getName());
            final IllegalArgumentException fromIterable = assertThrows(IllegalArgumentException.class,
                    () -> MongoDBBase.extractData(iterable(rows(new Document("_id", 1).append("v", value))), rowType), rowType.getName());

            assertAll(rowType.getName(), () -> assertTrue(document.getMessage().contains("a scalar row needs exactly one column"), document.getMessage()),
                    () -> assertTrue(document.getMessage().contains("[_id, v]"), document.getMessage()),
                    () -> assertTrue(map.getMessage().contains("a scalar row needs exactly one column"), map.getMessage()),
                    () -> assertTrue(fromIterable.getMessage().contains("a scalar row needs exactly one column"), fromIterable.getMessage()),
                    () -> assertThrows(IllegalArgumentException.class,
                            () -> MongoDBBase.extractData(rows(new Document("v", value).append("w", value)), rowType)),
                    () -> assertEquals(List.of("v"),
                            MongoDBBase.extractData(List.of("v"), rows(new Document("_id", 1).append("v", value)), rowType).columnNames()),
                    () -> assertInstanceOf(rowType, cell(MongoDBBase.extractData(List.of("v"), rows(new Document("_id", 1).append("v", value)), rowType), 0)));
        }

        final Dataset ids = MongoDBBase.extractData(rows(new Document("_id", "k")), Holder.class);

        assertAll(() -> assertEquals(List.of("_id"), ids.columnNames()), () -> assertEquals("k", ((Holder<?>) cell(ids, 0)).value()));
    }

    @Test
    void holderInstanceRowsAreScalarRows() {
        final Dataset selected = MongoDBBase.extractData(List.of("v"), rows(Holder.of(1), Holder.of(2)), Holder.class);

        assertAll(() -> assertEquals(List.of("v"), selected.columnNames()), () -> assertEquals(1, ((Holder<?>) cell(selected, 0)).value()),
                () -> assertEquals(2, ((Holder<?>) cell(selected, 1)).value()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(rows(Holder.of(1)), Holder.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(rows(Holder.of(1)), Object.class)));
    }

    @Test
    void atomicBooleanIsASingleValueRowType() {
        final Dataset flags = MongoDBBase.extractData(iterable(rows(new Document("v", true), new Document("v", false))), AtomicBoolean.class);

        assertAll(() -> assertEquals(List.of("v"), flags.columnNames()), () -> assertTrue(((AtomicBoolean) cell(flags, 0)).get()),
                () -> assertFalse(((AtomicBoolean) cell(flags, 1)).get()),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(iterable(rows(new Document("v", 5))), AtomicInteger.class)));
    }

    @Test
    void singleValueRowTypeNeverCutsALaterRowDown() {
        for (final boolean documents : new boolean[] { true, false }) {
            final Function<Object[], Object> row = kv -> {
                final Map<String, Object> map = documents ? new Document() : new BasicDBObject();
                for (int i = 0; i < kv.length; i += 2) {
                    map.put((String) kv[i], kv[i + 1]);
                }
                return map;
            };

            for (final Class<?> rowType : List.of(BsonInt32.class, Holder.class, MutableBoolean.class)) {
                final Object v1 = rowType == MutableBoolean.class ? Boolean.TRUE : 1;
                final Object v2 = rowType == MutableBoolean.class ? Boolean.FALSE : 2;
                final String name = documents + " " + rowType.getSimpleName();

                assertAll(name,
                        () -> assertIae("multiple non-_id fields",
                                () -> MongoDBBase.extractData(rows(row.apply(new Object[] { "a", v1 }), row.apply(new Object[] { "a", v2, "b", v2 })),
                                        rowType)),
                        () -> assertIae(
                                "Cannot read the field b into the column a", () -> MongoDBBase
                                        .extractData(rows(row.apply(new Object[] { "a", v1 }), row.apply(new Object[] { "b", v2 })), rowType)),
                        () -> assertIae("against the columns [_id, a]: a scalar row needs exactly one column",
                                () -> MongoDBBase.extractData(rows(row.apply(new Object[] { "_id", v1 }), row.apply(new Object[] { "_id", v2, "a", v2 })),
                                        rowType)),
                        () -> assertIae("multiple non-_id fields",
                                () -> MongoDBBase.extractData(iterable(rows(row.apply(new Object[] { "a", v1 }), row.apply(new Object[] { "a", v2, "b", v2 }))),
                                        rowType)),
                        () -> assertEquals(List.of("a"),
                                MongoDBBase
                                        .extractData(List.of("a"),
                                                rows(row.apply(new Object[] { "a", v1 }), row.apply(new Object[] { "_id", 7, "a", v2, "b", v2 })), rowType)
                                        .columnNames()));
            }
        }

        final Dataset idsOnly = MongoDBBase.extractData(rows(new Document("_id", "k"), new Document("_id", "m")), Holder.class);

        assertAll(() -> assertEquals(List.of("_id"), idsOnly.columnNames()), () -> assertEquals("m", ((Holder<?>) cell(idsOnly, 1)).value()));
    }

    @Test
    void singleValueRowTypeEmptyOrNullFirstRowAndNullCells() {
        final Dataset holders = MongoDBBase.extractData(rows(new Document(), new Document("a", 1), new Document("a", null), null), Holder.class);
        final Dataset flags = MongoDBBase.extractData(rows(null, new BasicDBObject("a", true)), MutableBoolean.class);
        final Dataset binaries = MongoDBBase.extractData(iterable(rows(new Document(), new Document("a", new Binary(new byte[] { 1 })))), Binary.class);
        final Dataset objects = MongoDBBase.extractData(rows(new Document(), new Document("a", 1)), Object.class);
        final Dataset selected = MongoDBBase.extractData(List.of("a"), rows(new Document("b", 1), new Document("a", 2)), Holder.class);

        assertAll(() -> assertEquals(List.of("a"), holders.columnNames()), () -> assertEquals(4, holders.size()), () -> assertNull(cell(holders, 0)),
                () -> assertEquals(1, ((Holder<?>) cell(holders, 1)).value()), () -> assertNull(cell(holders, 2)), () -> assertNull(cell(holders, 3)),
                () -> assertEquals(List.of("a"), flags.columnNames()), () -> assertNull(cell(flags, 0)),
                () -> assertEquals(MutableBoolean.of(true), cell(flags, 1)), () -> assertEquals(List.of("a"), binaries.columnNames()),
                () -> assertNull(cell(binaries, 0)), () -> assertInstanceOf(Binary.class, cell(binaries, 1)),
                () -> assertEquals(List.of("a"), objects.columnNames()), () -> assertNull(cell(objects, 0)), () -> assertEquals(1, cell(objects, 1)),
                () -> assertNull(cell(selected, 0)), () -> assertEquals(2, ((Holder<?>) cell(selected, 1)).value()),
                () -> assertIae("no row is a document or map holding a field", () -> MongoDBBase.extractData(rows(new Document(), null), Holder.class)));
    }

    @Test
    void singleValueRowTypeInstanceRowsAndLaterDocuments() {
        final Dataset holders = MongoDBBase.extractData(List.of("a"), rows(Holder.of(2), new Document("a", 1)), Holder.class);
        final Dataset holdersNoSelection = MongoDBBase.extractData(rows(Holder.of(2), new Document("a", 1)), Holder.class);
        final TimeZone tokyo = TimeZone.getTimeZone("Asia/Tokyo");
        final Dataset zones = MongoDBBase.extractData(rows(new Document("a", "Europe/Paris"), tokyo), TimeZone.class);

        assertAll(() -> assertEquals(1, ((Holder<?>) cell(holders, 1)).value()), () -> assertEquals(2, ((Holder<?>) cell(holders, 0)).value()),
                () -> assertEquals(List.of("a"), holdersNoSelection.columnNames()), () -> assertInstanceOf(Holder.class, cell(holdersNoSelection, 0)),
                () -> assertInstanceOf(Holder.class, cell(holdersNoSelection, 1)), () -> assertEquals(TimeZone.getTimeZone("Europe/Paris"), cell(zones, 0)),
                () -> assertSame(tokyo, cell(zones, 1)));
    }

    @Test
    void singleValueRowTypeUnconvertibleValueIsIllegalArgument() {
        assertAll(() -> assertIae("only text is read as TimeZone", () -> MongoDBBase.extractData(rows(new Document("a", true)), TimeZone.class)),
                () -> assertIae("only text is read as TimeZone",
                        () -> MongoDBBase.extractData(List.of("a"), rows(new BasicDBObject("a", List.of(1))), TimeZone.class)),
                () -> assertIae("java.lang.Number", () -> MongoDBBase.extractData(List.of("a"), rows(new Document("a", true)), Number.class)));
    }

    @Test
    void objectRowTypeIsOrderIndependentForMixedRows() {
        final List<Object> mapFirst = rows(new BasicDBObject("a", 1).append("b", 2), new Document("a", 2));
        final List<Object> documentFirst = rows(new Document("a", 2), new BasicDBObject("a", 1).append("b", 2));
        final Dataset scalarFirst = MongoDBBase.extractData(rows(99, new Document("a", 1)), Object.class);
        final Dataset documentThenScalar = MongoDBBase.extractData(rows(new Document("a", 1), 99), Object.class);

        assertAll(() -> assertIae("multiple non-_id fields", () -> MongoDBBase.extractData(mapFirst, Object.class)),
                () -> assertIae("multiple non-_id fields", () -> MongoDBBase.extractData(documentFirst, Object.class)),
                () -> assertEquals(List.of("a"), scalarFirst.columnNames()), () -> assertEquals(99, cell(scalarFirst, 0)),
                () -> assertEquals(1, cell(scalarFirst, 1)), () -> assertEquals(List.of("a"), documentThenScalar.columnNames()),
                () -> assertEquals(99, cell(documentThenScalar, 1)),
                () -> assertEquals(List.of("a", "b"), MongoDBBase.extractData(rows(new BasicDBObject("a", 1).append("b", 2)), Object.class).columnNames()));
    }

    @Test
    void singleValueRowsAreSingleCells() {
        final List<Object> singleValues = List.of(ByteBuffer.wrap(new byte[] { 1, 2 }), TimeZone.getTimeZone("UTC"), new GregorianCalendar(2020, 0, 1),
                Holder.of("x"));
        for (final Object value : singleValues) {
            for (final Class<?> target : List.of(Map.class, NameBean.class)) {
                final String label = value.getClass() + " as " + target.getSimpleName();
                final Dataset dataset = MongoDBBase.extractData(List.of("v"), List.of(value), target);

                assertEquals(List.of("v"), dataset.columnNames(), label);
                assertEquals(value, dataset.getColumn("v").get(0), label);
                assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(value), target), label);
            }
        }

        assertEquals(5, MongoDBBase.extractData(List.of("v"), List.of(5), NameBean.class).getColumn("v").get(0));
    }

    @Test
    void extractDataReadsMapRowsIntoBsonValueRowTypesAsScalarColumns() {
        final Binary b1 = new Binary(new byte[] { 1 });
        final Binary b2 = new Binary(new byte[] { 2 });
        final Code code = new Code("f()");
        final List<Object> binaryDocs = Arrays.asList(new Document("_id", 1).append("b", b1), new Document("_id", 2).append("b", b2));
        final List<Object> codeDocs = Arrays.asList(new Document("_id", 1).append("c", code));

        assertAll(() -> assertEquals(Arrays.asList("b"), new ArrayList<>(MongoDBBase.extractData(Arrays.asList("b"), binaryDocs, Binary.class).columnNames())),
                () -> assertEquals(Arrays.asList(b1, b2), MongoDBBase.extractData(Arrays.asList("b"), binaryDocs, Binary.class).getColumn("b")),
                () -> assertEquals(Arrays.asList(code), MongoDBBase.extractData(Arrays.asList("c"), codeDocs, Code.class).getColumn("c")),
                () -> assertEquals(Arrays.asList(b1), MongoDBBase.extractData(Arrays.asList(new BasicDBObject("b", b1)), Binary.class).getColumn("b")),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(codeDocs, Code.class)),
                () -> assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(Arrays.asList("b", "_id"), binaryDocs, Binary.class)));
    }

    @Test
    void extractDataReadsBsonValueFieldOfAnObjectRowTypeAsScalar() {
        final Binary binary = new Binary(new byte[] { 1 });

        assertAll(
                () -> assertEquals(Arrays.asList(binary),
                        MongoDBBase.extractData(Arrays.asList("b"), Arrays.asList(new Document("_id", 1).append("b", binary)), Object.class).getColumn("b")),
                () -> assertEquals(Arrays.asList("s"),
                        MongoDBBase.extractData(Arrays.asList("b"), Arrays.asList(new Document("_id", 1).append("b", "s")), Object.class).getColumn("b")));
    }

    // ---- Executor dataset query boundaries ----

    @Test
    @SuppressWarnings("unchecked")
    void rawQueriesReadEachDocumentBeforeAdvancingAndPadSparseColumns() throws Exception {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final var cursors = MongoIterableStubs.stubRows(found, new AbstractList<Document>() {
            private final Document row = new Document();

            @Override
            public Document get(final int index) {
                row.clear();
                return switch (index) {
                    case 0 -> row.append("first", 1);
                    case 1 -> row;
                    case 2 -> row.append("nested", new Document("value", 3));
                    case 3 -> row.append("first", 4).append("last", 5);
                    default -> throw new IndexOutOfBoundsException();
                };
            }

            @Override
            public int size() {
                return 4;
            }
        });

        final Document filter = new Document();
        final Dataset inferred = executor.query(filter);
        assertEquals(List.of("first", "nested", "last"), inferred.columnNames());
        assertEquals(Arrays.asList(1, null, null, 4), inferred.getColumn("first"));
        assertEquals(Arrays.asList(null, null, new Document("value", 3), null), inferred.getColumn("nested"));
        assertEquals(Arrays.asList(null, null, null, 5), inferred.getColumn("last"));

        final List<String> names = List.of("nested.value", "first");
        final Dataset selected = executor.async().query(names, filter, Map.class).get(5, TimeUnit.SECONDS);
        assertEquals(names, selected.columnNames());
        assertEquals(Arrays.asList(null, null, 3, null), selected.getColumn("nested.value"));
        assertEquals(inferred.getColumn("first"), selected.getColumn("first"));
        assertEquals(2, cursors.size());
        assertTrue(cursors.stream().allMatch(MongoIterableStubs.ListCursor::isClosed));
    }

    @Test
    @SuppressWarnings("unchecked")
    void rawQueriesPreferCursorFailuresAndRetainMapDatasetValidationRules() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Document filter = new Document();

        final Document malformed = new Document("a", 1);
        final Document valid = new Document("a", new Document("b", 2));
        final var cursors = MongoIterableStubs.stubRows(found, List.of(malformed, valid, MongoIterableStubs.CURSOR_FAILURE));
        assertThrows(MongoException.class, () -> executor.query(List.of("a.b"), filter, Map.class));
        assertTrue(cursors.get(0).isClosed());

        final var completed = MongoIterableStubs.stubRows(found, List.of(malformed, valid));
        assertThrows(ClassCastException.class, () -> executor.query(List.of("a.b"), filter, Map.class));
        assertEquals(2, completed.getFirst().rowsRead());
        assertTrue(completed.getFirst().isClosed());

        MongoIterableStubs.stubRows(found, List.of(new Document()));
        assertThrows(IllegalArgumentException.class, () -> executor.query(filter));
        MongoIterableStubs.stubRows(found, Arrays.asList(null, new Document("x", 1)));
        assertThrows(IllegalArgumentException.class, () -> executor.query(filter));
        assertEquals(Arrays.asList(null, 1), executor.query(List.of("x"), filter, Document.class).getColumn("x"));
        MongoIterableStubs.stubRows(found, Arrays.asList((Document) null));
        assertEquals(0, executor.query(filter).size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void scalarProjectionsDistinguishRepeatedAndDistinctFieldsAndEmptyQueriesRetainSchema() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Document filter = new Document();
        final Document nested = new Document("a", new Document("b", 7));

        MongoIterableStubs.stubRows(found, List.of(nested));
        assertEquals(List.of(7), executor.list(List.of("a.b", "a.b"), filter, Integer.class));
        final List<String> columns = List.of("a.b", "value");
        MongoIterableStubs.stubRows(found, List.of(nested.append("value", 8)));
        assertThrows(IllegalArgumentException.class, () -> executor.list(columns, filter, Integer.class));

        MongoIterableStubs.stubRows(found, List.of());
        final Dataset empty = executor.query(columns, filter, LinkedHashMap.class);
        assertEquals(columns, empty.columnNames());
        assertEquals(0, empty.size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void beanColumnsUseConvertedIdentifierAndExactColumnNames() throws Exception {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final Document filter = new Document();
        final ObjectId id = new ObjectId();
        final List<Document> rows = List.of(new Document("_id", id).append("UPC", "5").append("upc", "6"), new Document("upc", "7"));
        final var cursors = MongoIterableStubs.stubRows(found, rows);
        final List<String> names = List.of("upc", "_id", "UPC");

        for (final Dataset result : List.of(executor.query(names, filter, Item.class),
                executor.async().query(names, filter, Item.class).get(5, TimeUnit.SECONDS))) {
            assertEquals(names, result.columnNames());
            assertEquals(Arrays.asList(id.toHexString(), null), result.getColumn("_id"));
            assertEquals(Arrays.asList(5, null), result.getColumn("UPC"));
            assertEquals(List.of(6, 7), result.getColumn("upc"));
        }
        assertEquals(2, cursors.size());
        assertTrue(cursors.stream().allMatch(MongoIterableStubs.ListCursor::isClosed));
    }

    @Test
    @SuppressWarnings("unchecked")
    void aDottedColumnUsesTheRawDocumentValueAfterValidatingTheBean() {
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        final FindIterable<Document> found = mock(FindIterable.class, RETURNS_SELF);
        when(collection.find(any(Bson.class))).thenReturn(found);
        final var executor = new MongoCollectionExecutor(collection, new AsyncExecutor(Runnable::run));
        final List<String> names = List.of("item.upc", "count");
        MongoIterableStubs.stubRows(found, List.of(new Document("item", new Document("upc", "7")).append("count", "12")));
        final Dataset dataset = executor.query(names, new Document(), Stock.class);
        assertEquals(List.of("7"), dataset.getColumn("item.upc"));
        assertEquals(List.of(12), dataset.getColumn("count"));

        MongoIterableStubs.stubRows(found, List.of(new Document("item", new Document("upc", "not a number"))));
        assertThrows(IllegalArgumentException.class, () -> executor.query(names, new Document(), Stock.class));
    }

    @Test
    void extractDataCoversMultiColumnScalarAllNullScalarDelayQueueBsonRowsAndBeanProjectionCache() {
        // Multi-column selectPropNames with _id + 1 field on scalar rowType hits readDatasetRow multi-column guard (L7268)
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(List.of("_id", "a"), List.of(new Document("_id", 1).append("a", "x")), String.class));

        // All-null scalar results without selectPropNames hits newDatasetNamedByRows fallback (L7523, L7527, L7534)
        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(null, List.of(new Document("a", null)), String.class));

        // Primitive array single-cell row with selectPropNames (L7271)
        final Dataset primitiveArrayDs = MongoDBBase.extractData(List.of("a"), List.of(new Document("a", List.of(1, 2))), int[].class);
        assertArrayEquals(new int[] { 1, 2 }, (int[]) primitiveArrayDs.get(0, 0));

        // Single-value BsonDocument row missing selected field (L7419), present BsonValue field (L7419),
        // empty column name (L7390), and mixed Map/non-Map rows (L7390)
        final Dataset missingBsonDs = MongoDBBase.extractData(List.of("missing"), List.of(new BsonDocument("a", new BsonInt32(1))), Binary.class);
        assertNull(missingBsonDs.get(0, 0));

        final Binary b1 = new Binary(new byte[] { 1 });
        final Binary b2 = new Binary(new byte[] { 2 });
        final Dataset presentBsonDs = MongoDBBase.extractData(List.of("a"), List.of(new BsonDocument("a", new org.bson.BsonBinary(new byte[] { 1 }))),
                Binary.class);
        assertEquals(b1, presentBsonDs.get(0, 0));

        final Dataset mixedBinaryDs = MongoDBBase.extractData(List.of("a"), List.of(new Document("a", b1), b2), Binary.class);
        assertEquals(b1, mixedBinaryDs.get(0, 0));
        assertEquals(b2, mixedBinaryDs.get(1, 0));

        assertThrows(IllegalArgumentException.class, () -> MongoDBBase.extractData(List.of(""), List.of(new Document("", b1)), Binary.class));

        // Literal dotted key present in document (L7581)
        final Dataset literalDotDs = MongoDBBase.extractData(List.of("a.b"), List.of(new Document("a.b", 9)), LinkedHashMap.class);
        assertEquals(9, (Integer) literalDotDs.get(0, 0));

        // DelayQueue rejected for multi-column positional extractData (L8175) & BsonArray with BsonDocument first row (L8168)
        assertThrows(IllegalArgumentException.class,
                () -> MongoDBBase.extractData(List.of("a", "b"), List.of(new Document("a", 1).append("b", 2)), DelayQueue.class));
        final Dataset bsonArrDs = MongoDBBase.extractData(null, List.of(new BsonDocument("a", new BsonInt32(1))), BsonArray.class);
        assertEquals(1, bsonArrDs.size());

        // BeanProjection.toMap repeated bean type (L7105) & record without id property selecting _id (L7142-7143)
        final Dataset mapFromRecs = MongoDBBase.extractData(List.of("name", "_id"),
                List.of(new NoIdRecord("a"), new NoIdRecord("b"), new Document("name", "c")), LinkedHashMap.class);
        assertEquals(3, mapFromRecs.size());
        assertEquals("a", mapFromRecs.get(0, 0));
        assertEquals("b", mapFromRecs.get(1, 0));

        // positionalField with BsonNull targeting BsonValue[] vs BsonString[] (L6679)
        assertArrayEquals(new BsonValue[] { BsonNull.VALUE }, MongoDBBase.readRow(new Document("a", BsonNull.VALUE), BsonValue[].class));
        assertArrayEquals(new BsonString[] { null }, MongoDBBase.readRow(new Document("a", BsonNull.VALUE), BsonString[].class));
    }

    // ---- Helpers ----

    private static List<Object> rows(final Object... values) {
        return Arrays.asList(values);
    }

    private static MongoIterable<Object> iterable(final List<?> rows) {
        return MongoDBBaseTestFixtures.iterableOf(rows);
    }

    private static Object cell(final Dataset dataset, final int row) {
        return dataset.get(row, 0);
    }

    private static Object[] firstRow(final Dataset dataset) {
        return dataset.toList(Object[].class).get(0);
    }

    private static List<Object> row(final Object... values) {
        return Arrays.asList(values);
    }

    private static List<List<Object>> rowsOf(final Dataset dataset) {
        final List<List<Object>> out = new ArrayList<>();
        for (int i = 0; i < dataset.size(); i++) {
            out.add(dataset.getRow(i));
        }
        return out;
    }

    private static List<Object> datasetShape(final Dataset dataset) {
        return Arrays.asList(dataset.columnNames(), dataset.toList(Map.class));
    }

    private static void assertIae(final String expectedFragment, final Executable call) {
        final IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, call);
        assertTrue(ex.getMessage().contains(expectedFragment), () -> "Expected '" + expectedFragment + "' in: " + ex.getMessage());
    }

    // ---- Fixture types ----

    public static class NameBean {
        private String name;

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    public static class ValueBean {
        private String value;

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public static class OtherValueBean {
        private String value;

        public String getValue() {
            return value;
        }

        public void setValue(final String value) {
            this.value = value;
        }
    }

    public static class ObjectIdRow {
        private ObjectId id;
        private String name;

        public ObjectId getId() {
            return id;
        }

        public void setId(final ObjectId id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }
    }

    @Entity
    public static class PlainEntityMap extends HashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    public static class Row {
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
    }

    public static class CountRow {
        @Id
        private String key;
        @Column("row_count")
        private int count;

        public String getKey() {
            return key;
        }

        public void setKey(final String key) {
            this.key = key;
        }

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }
    }

    public static class LongValues extends LinkedHashMap<String, Long> {
        private static final long serialVersionUID = 1L;
    }

    public static class NumericRowBean {
        private String count;

        public NumericRowBean() {
        }

        public NumericRowBean(final String count) {
            this.count = count;
        }

        public String getCount() {
            return count;
        }

        public void setCount(final String count) {
            this.count = count;
        }
    }

    public static class DecimalBean {
        private Decimal128 amount;

        public Decimal128 getAmount() {
            return amount;
        }

        public void setAmount(final Decimal128 amount) {
            this.amount = amount;
        }
    }

    @Entity
    public static class EntityMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
    }

    @Entity
    public static class OwnedEntityMap extends LinkedHashMap<String, Object> {
        private static final long serialVersionUID = 1L;
        private String owner;

        public String getOwner() {
            return owner;
        }

        public void setOwner(final String owner) {
            this.owner = owner;
        }
    }

    @Entity
    public static class EntityLongs extends ArrayList<Long> {
        private static final long serialVersionUID = 1L;

        public EntityLongs() {
        }

        public EntityLongs(final List<Long> values) {
            super(values);
        }
    }

    public static class Item {
        @Id
        private String itemId;
        @Column(name = "UPC")
        public Integer primaryCode;
        @Column(name = "upc")
        public Integer secondaryCode;

        public String getItemId() {
            return itemId;
        }

        public void setItemId(final String itemId) {
            this.itemId = itemId;
        }
    }

    public record Stock(Item item, Integer count) {
    }

    public record NoIdRecord(String name) {
    }
}
