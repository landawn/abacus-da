package com.landawn.abacus.da.gcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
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
import com.landawn.abacus.query.QueryUtil;
import com.landawn.abacus.util.Dataset;

/**
 * Column-to-property plans of nested {@code STRUCT} bean values in {@link BigQueryExecutor}: a {@code STRUCT} bean property
 * (plain or parameterized), a {@code REPEATED STRUCT} property nested in a {@code STRUCT}, and the {@code STRUCT} /
 * {@code REPEATED STRUCT} property columns of extractData's bean-class Dataset each build one plan per result (counted
 * through {@code QueryUtil.columnToPropNameMap}, which every plan construction calls once), with the same mapped values,
 * and results with different sub-schemas for the same bean classes each map with their own plans.
 */
public class BigQueryExecutorFix11Test extends BigQueryExecutorTestSupport {

    public static class Fx11Item {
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

    public static class Fx11Customer {
        private String name;
        private Long age;
        private List<Fx11Item> items;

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

        public List<Fx11Item> getItems() {
            return items;
        }

        public void setItems(final List<Fx11Item> items) {
            this.items = items;
        }
    }

    public static class Fx11Order {
        private String id;
        private Fx11Customer customer;
        private FixBq2Box<Long> box;
        private List<Fx11Item> items;

        public String getId() {
            return id;
        }

        public void setId(final String id) {
            this.id = id;
        }

        public Fx11Customer getCustomer() {
            return customer;
        }

        public void setCustomer(final Fx11Customer customer) {
            this.customer = customer;
        }

        public FixBq2Box<Long> getBox() {
            return box;
        }

        public void setBox(final FixBq2Box<Long> box) {
            this.box = box;
        }

        public List<Fx11Item> getItems() {
            return items;
        }

        public void setItems(final List<Fx11Item> items) {
            this.items = items;
        }
    }

    private static final FieldList ITEM_FIELDS = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("qty", StandardSQLTypeName.INT64));

    private static final FieldList CUSTOMER_FIELDS = FieldList.of(Field.of("name", StandardSQLTypeName.STRING), Field.of("age", StandardSQLTypeName.INT64),
            verifyRepeatedStruct("items", ITEM_FIELDS));

    private static final FieldList ORDER_FIELDS = FieldList.of(Field.of("id", StandardSQLTypeName.STRING), fixBq2Struct("customer", CUSTOMER_FIELDS),
            fixBq2Struct("box", fixBq2ValueFields(StandardSQLTypeName.INT64)), verifyRepeatedStruct("items", ITEM_FIELDS));

    private static TableResult result(final FieldList fields, final List<FieldValueList> rows) {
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

    private static FieldValue item(final String name, final String qty) {
        return fixBqRecord(verifyCell(name), verifyCell(qty));
    }

    // Three rows in the SDK's shape (STRUCTs without an attached schema): the second has a NULL customer and an empty items value.
    private static List<FieldValueList> orderRows() {
        return List.of(
                FieldValueList.of(List.of(verifyCell("o1"), fixBqRecord(verifyCell("c1"), verifyCell("30"), fixBqRepeated(item("a", "1"), item("b", null))),
                        fixBqRecord(verifyCell("7")), fixBqRepeated(item("x", "9"))), ORDER_FIELDS),
                FieldValueList.of(List.of(verifyCell("o2"), verifyCell(null), fixBqRecord(verifyCell("8")), fixBqRepeated()), ORDER_FIELDS),
                FieldValueList.of(List.of(verifyCell("o3"), fixBqRecord(verifyCell("c3"), verifyCell("50"), fixBqRepeated(item("c", "3"))),
                        fixBqRecord(verifyCell("9")), fixBqRepeated(item("y", "10"), item("z", null))), ORDER_FIELDS));
    }

    /** Runs {@code call} counting the plan constructions per bean class (one {@code columnToPropNameMap} call each). */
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
        counts.put(Fx11Customer.class, new AtomicInteger());
        counts.put(FixBq2Box.class, new AtomicInteger());
        counts.put(Fx11Item.class, new AtomicInteger());
        return counts;
    }

    private static void assertItems(final List<Fx11Item> items, final List<String> names, final List<Long> quantities, final String message) {
        assertEquals(names, items.stream().map(Fx11Item::getName).toList(), message);
        assertEquals(quantities, items.stream().map(Fx11Item::getQty).toList(), message);
    }

    private static void assertCustomer(final Fx11Customer customer, final String name, final Long age, final List<String> itemNames,
            final List<Long> itemQuantities, final String message) {
        assertEquals(name, customer.getName(), message);
        assertEquals(age, customer.getAge(), message);
        assertItems(customer.getItems(), itemNames, itemQuantities, message);
    }

    private static void assertBox(final Object box, final long value, final String message) {
        assertInstanceOf(FixBq2Box.class, box, message);
        // A parameterized bean property is mapped with its type arguments: the value is a Long, not the cell text.
        assertEquals(Long.valueOf(value), assertInstanceOf(Long.class, ((FixBq2Box<?>) box).getValue(), message), message);
    }

    private static void assertOrders(final List<Fx11Order> orders, final String message) {
        assertEquals(List.of("o1", "o2", "o3"), orders.stream().map(Fx11Order::getId).toList(), message);
        assertCustomer(orders.get(0).getCustomer(), "c1", 30L, List.of("a", "b"), java.util.Arrays.asList(1L, null), message);
        assertNull(orders.get(1).getCustomer(), message);
        assertCustomer(orders.get(2).getCustomer(), "c3", 50L, List.of("c"), List.of(3L), message);
        assertBox(orders.get(0).getBox(), 7, message);
        assertBox(orders.get(1).getBox(), 8, message);
        assertBox(orders.get(2).getBox(), 9, message);
        assertItems(orders.get(0).getItems(), List.of("x"), List.of(9L), message);
        assertEquals(List.of(), orders.get(1).getItems(), message);
        assertItems(orders.get(2).getItems(), List.of("y", "z"), java.util.Arrays.asList(10L, null), message);
    }

    /**
     * toList and stream build the plan of a plain {@code STRUCT} bean property ({@code customer}), of a parameterized one
     * ({@code box}: {@code FixBq2Box<Long>}) and of the bean elements of a {@code REPEATED STRUCT} nested in that
     * {@code STRUCT} ({@code customer.items}) once per result: Customer 1, Box 1, Item 2 (the top-level {@code items} column and
     * {@code customer.items}). Fails where each STRUCT value builds its own plan (one per non-NULL value). The mapped values
     * are unchanged.
     */
    @Test
    public void structBeanPropertyPlansAreBuiltOncePerResult() throws Exception {
        final TableResult result = result(ORDER_FIELDS, orderRows());
        final BigQueryExecutor executor = executorReturning(result);
        final List<Callable<List<Fx11Order>>> reads = List.of(() -> BigQueryExecutor.toList(result, Fx11Order.class),
                () -> executor.list(Fx11Order.class, "SELECT * FROM t"), () -> executor.stream(Fx11Order.class, "SELECT * FROM t").toList());

        for (int i = 0; i < reads.size(); i++) {
            final Map<Class<?>, AtomicInteger> counts = nestedCounters();
            final List<Fx11Order> orders = countingPlans(counts, reads.get(i));

            assertEquals(1, counts.get(Fx11Customer.class).get(), "customer plans, read " + i);
            assertEquals(1, counts.get(FixBq2Box.class).get(), "box plans, read " + i);
            assertEquals(2, counts.get(Fx11Item.class).get(), "item plans, read " + i);
            assertOrders(orders, "read " + i);
        }
    }

    /**
     * extractData's bean-class Dataset builds the plan of a {@code STRUCT} property column, of a parameterized one and of a
     * {@code REPEATED STRUCT} property column (also the one nested in the {@code STRUCT}) once per result: Customer 1, Box 1,
     * Item 2. Fails where each cell builds its own plan (one per non-NULL value). The column values are the values toList
     * maps.
     */
    @Test
    public void extractDataNestedPlansAreBuiltOncePerResult() throws Exception {
        final TableResult result = result(ORDER_FIELDS, orderRows());
        final Map<Class<?>, AtomicInteger> counts = nestedCounters();
        final Dataset dataset = countingPlans(counts, () -> BigQueryExecutor.extractData(result, Fx11Order.class));

        assertEquals(1, counts.get(Fx11Customer.class).get(), "customer plans");
        assertEquals(1, counts.get(FixBq2Box.class).get(), "box plans");
        assertEquals(2, counts.get(Fx11Item.class).get(), "item plans");

        final List<Object> customers = dataset.getColumn("customer");
        assertCustomer((Fx11Customer) customers.get(0), "c1", 30L, List.of("a", "b"), java.util.Arrays.asList(1L, null), "row 0");
        assertNull(customers.get(1));
        assertCustomer((Fx11Customer) customers.get(2), "c3", 50L, List.of("c"), List.of(3L), "row 2");

        final List<Object> boxes = dataset.getColumn("box");
        assertBox(boxes.get(0), 7, "row 0");
        assertBox(boxes.get(1), 8, "row 1");
        assertBox(boxes.get(2), 9, "row 2");

        final List<Object> items = dataset.getColumn("items");
        assertItems(castItems(items.get(0)), List.of("x"), List.of(9L), "row 0");
        assertEquals(List.of(), items.get(1));
        assertItems(castItems(items.get(2)), List.of("y", "z"), java.util.Arrays.asList(10L, null), "row 2");
    }

    @SuppressWarnings("unchecked")
    private static List<Fx11Item> castItems(final Object value) {
        return (List<Fx11Item>) value;
    }

    /**
     * Two results whose sub-schemas for the same bean classes differ (Customer's fields reordered with an unmatched extra
     * field, Item's reordered) each map with their own plans, whichever is read first, through toList and extractData.
     */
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
        final TableResult first = result(ORDER_FIELDS, orderRows());
        final TableResult second = result(orderFields2, rows2);

        for (int pass = 0; pass < 2; pass++) {
            final List<Fx11Order> a = BigQueryExecutor.toList(pass == 0 ? first : second, Fx11Order.class);
            final List<Fx11Order> b = BigQueryExecutor.toList(pass == 0 ? second : first, Fx11Order.class);
            final List<Fx11Order> orders = pass == 0 ? a : b;
            final List<Fx11Order> orders2 = pass == 0 ? b : a;

            assertOrders(orders, "pass " + pass);
            assertEquals(List.of("o4", "o5"), orders2.stream().map(Fx11Order::getId).toList(), "pass " + pass);
            assertCustomer(orders2.get(0).getCustomer(), "c4", 60L, List.of("p"), List.of(4L), "pass " + pass);
            assertCustomer(orders2.get(1).getCustomer(), "c5", 70L, List.of(), List.of(), "pass " + pass);
            assertNull(orders2.get(0).getBox(), "pass " + pass);
            assertItems(orders2.get(0).getItems(), List.of("q"), List.of(5L), "pass " + pass);
            assertItems(orders2.get(1).getItems(), List.of("r"), java.util.Arrays.asList((Long) null), "pass " + pass);
        }

        final Dataset dataset = BigQueryExecutor.extractData(first, Fx11Order.class);
        final Dataset dataset2 = BigQueryExecutor.extractData(second, Fx11Order.class);
        assertCustomer((Fx11Customer) dataset.getColumn("customer").get(0), "c1", 30L, List.of("a", "b"), java.util.Arrays.asList(1L, null), "dataset");
        assertCustomer((Fx11Customer) dataset2.getColumn("customer").get(0), "c4", 60L, List.of("p"), List.of(4L), "dataset2");
        assertCustomer((Fx11Customer) dataset2.getColumn("customer").get(1), "c5", 70L, List.of(), List.of(), "dataset2");
        assertItems(castItems(dataset2.getColumn("items").get(1)), List.of("r"), java.util.Arrays.asList((Long) null), "dataset2");
    }

    /**
     * A {@code STRUCT} value narrower than its sub-schema still fails with the schema-width message after an earlier row built
     * and cached the {@code STRUCT}'s plan, in toList and extractData.
     */
    @Test
    public void narrowStructAfterCachedPlanStillFails() throws Exception {
        final List<FieldValueList> rows = List.of(orderRows().get(0), FieldValueList
                .of(List.of(verifyCell("o9"), fixBqRecord(verifyCell("c9"), verifyCell("1")), fixBqRecord(verifyCell("1")), fixBqRepeated()), ORDER_FIELDS));

        assertEquals("Schema field count (3) does not match row value count (2)",
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.toList(result(ORDER_FIELDS, rows), Fx11Order.class)).getMessage());
        assertEquals("Schema field count (3) does not match row value count (2)",
                assertThrows(IllegalArgumentException.class, () -> BigQueryExecutor.extractData(result(ORDER_FIELDS, rows), Fx11Order.class)).getMessage());
    }

    /**
     * The public single-row toEntity builds its plans per call (documented on the plan): each call builds one Customer plan,
     * and within the call the two elements of {@code customer.items} share one Item plan (plus one for the top-level
     * {@code items} column).
     */
    @Test
    public void publicToEntityBuildsItsPlansPerCall() throws Exception {
        final FieldValueList row = orderRows().get(0);

        for (int call = 1; call <= 2; call++) {
            final Map<Class<?>, AtomicInteger> counts = nestedCounters();
            final Fx11Order order = countingPlans(counts, () -> BigQueryExecutor.toEntity(ORDER_FIELDS, row, Fx11Order.class));

            assertEquals(1, counts.get(Fx11Customer.class).get(), "call " + call);
            assertEquals(1, counts.get(FixBq2Box.class).get(), "call " + call);
            assertEquals(2, counts.get(Fx11Item.class).get(), "call " + call);
            assertCustomer(order.getCustomer(), "c1", 30L, List.of("a", "b"), java.util.Arrays.asList(1L, null), "call " + call);
            assertBox(order.getBox(), 7, "call " + call);
            assertItems(order.getItems(), List.of("x"), List.of(9L), "call " + call);
        }
    }
}
